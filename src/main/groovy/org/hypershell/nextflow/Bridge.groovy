// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicLong

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j

/**
 * The JVM end of `bridge.py`: one Python process per run, speaking JSON lines.
 *
 * Requests go out on the child's stdin and responses come back on its stdout, matched by id, so
 * any thread may call. A reader thread completes each caller's future. Everything the child writes
 * to stderr goes to `bridge.log` beside it.
 *
 * A call that times out, or finds the child gone, throws a `BridgeException` of kind `unavailable`
 * and leaves the bridge marked broken; the next call starts a fresh child (at most once per
 * `restartBackoff`) and repeats the `hello` handshake. Callers decide which kinds are transient:
 * see `BridgeException.isTransient()`.
 */
@Slf4j(category = 'nextflow.hypershell.Bridge')
@CompileStatic
class Bridge implements Closeable {

    static final int PROTOCOL = 1

    private final List<String> command
    private final Map<String, String> environment
    private final Path workDir
    private final Path logFile
    private final long restartBackoffMillis

    private final AtomicLong nextId = new AtomicLong(1)
    private final Map<Long, CompletableFuture<Map>> pending = new ConcurrentHashMap<>()
    private final Object startLock = new Object()

    private volatile Process process
    private volatile Writer stdin
    private volatile boolean closed
    private volatile long lastStart
    private volatile Map hello
    private volatile BridgeException fatal

    Bridge(List<String> command, Map<String, String> environment, Path workDir, Path logFile,
           long restartBackoffMillis = 10_000) {
        this.command = command
        this.environment = environment
        this.workDir = workDir
        this.logFile = logFile
        this.restartBackoffMillis = restartBackoffMillis
    }

    /** What the bridge reported at its last handshake: HyperShell's version, the database, the site. */
    Map getHello() { hello }

    /** Start the child and shake hands. Throws a non-transient exception if HyperShell can't be used. */
    Map start(long timeoutMillis = 120_000) {
        ensureStarted(timeoutMillis)
        return hello
    }

    /**
     * Send one request and wait for its response.
     *
     * @return the response's `result`
     * @throws BridgeException with the bridge's `kind` and message, or `unavailable`
     */
    Map call(String op, Map args = [:], long timeoutMillis = 60_000) {
        ensureStarted(timeoutMillis)
        return send(op, args, timeoutMillis)
    }

    boolean isAlive() {
        final child = process
        return child != null && child.isAlive()
    }

    @Override
    void close() {
        closed = true
        final child = process
        if( child == null )
            return
        try {
            stdin?.close()  // EOF: the bridge exits on its own
        }
        catch( IOException ignored ) { }
        if( !child.waitFor(5, TimeUnit.SECONDS) ) {
            child.destroy()
            if( !child.waitFor(5, TimeUnit.SECONDS) )
                child.destroyForcibly()
        }
        failPending(new BridgeException('unavailable', 'the bridge was closed'))
    }

    private void ensureStarted(long timeoutMillis) {
        if( isAlive() && hello != null )
            return
        synchronized( startLock ) {
            if( isAlive() && hello != null )
                return
            if( closed )
                throw new BridgeException('unavailable', 'the bridge was closed')
            if( fatal != null )
                throw fatal
            final now = System.currentTimeMillis()
            if( process != null && now - lastStart < restartBackoffMillis )
                throw new BridgeException('unavailable', 'the bridge stopped and is waiting to restart; see ' + logFile)
            if( process != null ) {
                log.warn "[HYPERSHELL] The bridge process stopped (exit ${exitOf(process)}); restarting it -- see ${logFile}"
                process.destroyForcibly()
            }
            lastStart = now
            hello = null
            try {
                launch()
            }
            catch( IOException e ) {
                throw new BridgeException('unavailable', "cannot start the bridge (${command.join(' ')}): ${e.message}")
            }
            final Map result
            try {
                result = send('hello', [protocol: PROTOCOL], timeoutMillis)
            }
            catch( BridgeException e ) {
                if( !e.isTransient() ) {
                    // HyperShell itself is unusable (version, configuration): no restart will fix it.
                    fatal = e
                    markBroken()
                }
                throw e
            }
            log.debug "[HYPERSHELL] Bridge ready: ${result}"
            hello = result
        }
    }

    private void launch() {
        final builder = new ProcessBuilder(command)
        builder.directory(workDir.toFile())
        builder.environment().clear()
        builder.environment().putAll(environment)
        builder.redirectError(ProcessBuilder.Redirect.appendTo(logFile.toFile()))
        final child = builder.start()
        process = child
        stdin = new BufferedWriter(new OutputStreamWriter(child.outputStream, StandardCharsets.UTF_8))
        final reader = new Thread({ readResponses(child) } as Runnable, 'nf-hypershell-bridge-reader')
        reader.daemon = true
        reader.start()
    }

    private Map send(String op, Map args, long timeoutMillis) {
        final id = nextId.getAndIncrement()
        final future = new CompletableFuture<Map>()
        pending.put(id, future)
        try {
            final request = new LinkedHashMap<String, Object>(args)
            request.put('id', id)
            request.put('op', op)
            final line = JsonOutput.toJson(request)
            synchronized( this ) {
                final out = stdin
                if( out == null )
                    throw new BridgeException('unavailable', 'the bridge is not running')
                out.write(line)
                out.write('\n')
                out.flush()
            }
            final response = future.get(timeoutMillis, TimeUnit.MILLISECONDS)
            if( response.ok == true )
                return (response.result ?: [:]) as Map
            throw new BridgeException((response.kind ?: 'internal') as String,
                    (response.error ?: 'the bridge reported an error without a message') as String)
        }
        catch( TimeoutException ignored ) {
            markBroken()
            throw new BridgeException('unavailable', "the bridge did not answer '${op}' within ${timeoutMillis} ms")
        }
        catch( ExecutionException e ) {
            if( e.cause instanceof BridgeException )
                throw e.cause as BridgeException
            throw new BridgeException('unavailable', e.cause?.message ?: e.message)
        }
        catch( IOException e ) {
            markBroken()
            throw new BridgeException('unavailable', "cannot write to the bridge: ${e.message}")
        }
        finally {
            pending.remove(id)
        }
    }

    private void readResponses(Process child) {
        final slurper = new JsonSlurper()
        try {
            final reader = new BufferedReader(new InputStreamReader(child.inputStream, StandardCharsets.UTF_8))
            String line
            while( (line = reader.readLine()) != null ) {
                if( !line.trim() )
                    continue
                final Map response = parse(slurper, line)
                if( response == null ) {
                    log.warn "[HYPERSHELL] Ignoring a line from the bridge that is not JSON: ${line.take(200)}"
                    continue
                }
                if( response.id == null ) {
                    log.warn "[HYPERSHELL] The bridge refused a request: ${response.error}"
                    continue
                }
                pending.get(response.id as Long)?.complete(response)
            }
        }
        catch( IOException e ) {
            log.debug "[HYPERSHELL] Bridge output closed: ${e.message}"
        }
        if( process.is(child) )
            failPending(new BridgeException('unavailable', "the bridge exited (status ${exitOf(child)}); see ${logFile}"))
    }

    private static Map parse(JsonSlurper slurper, String line) {
        try {
            final value = slurper.parseText(line)
            return value instanceof Map ? value as Map : null
        }
        catch( Exception ignored ) {
            return null
        }
    }

    private void markBroken() {
        final child = process
        if( child != null && child.isAlive() )
            child.destroyForcibly()
    }

    private void failPending(BridgeException error) {
        for( CompletableFuture<Map> future : pending.values() )
            future.completeExceptionally(error)
    }

    private static String exitOf(Process child) {
        try {
            return child.isAlive() ? 'running' : String.valueOf(child.exitValue())
        }
        catch( IllegalThreadStateException ignored ) {
            return 'unknown'
        }
    }
}
