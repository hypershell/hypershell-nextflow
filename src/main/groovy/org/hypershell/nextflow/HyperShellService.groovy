// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.Session
import nextflow.exception.AbortOperationException

/**
 * Everything one run shares: the bridge, the managed cluster, the submission queue and the
 * status of every task in flight.
 *
 * Nothing starts until the first task is submitted, so a run whose tasks are all cached never
 * starts a cluster. Submissions and cancellations go out from one worker thread in batches
 * (DESIGN.md, decision 2). Status is refreshed on the monitor's thread, at most once per
 * `refreshMillis`, in one request for every task in flight (decision 3). A failed refresh keeps
 * the last known rows and reports `available == false`; handlers then wait or fall back to the
 * work directory, and never fail a task over it.
 */
@Slf4j
@CompileStatic
class HyperShellService {

    static final String BRIDGE = 'bridge.py'

    final HyperShellConfig config
    final Session session
    final Path runDir
    final String runId
    final long refreshMillis

    private final LinkedBlockingQueue<HyperShellTaskHandler> submissions = new LinkedBlockingQueue<>()
    private final ConcurrentLinkedQueue<String> cancellations = new ConcurrentLinkedQueue<>()
    private final Set<String> inflight = ConcurrentHashMap.<String>newKeySet()
    private final Map<String, Map> rows = new ConcurrentHashMap<>()
    private final Set<String> missing = ConcurrentHashMap.<String>newKeySet()

    private Bridge bridge
    private ManagedCluster cluster
    private Thread worker
    private volatile boolean started
    private volatile boolean terminated
    private volatile Throwable startError
    private volatile long lastRefresh
    private volatile boolean available = true
    private volatile long lastWarning
    private volatile boolean clusterFailureReported

    HyperShellService(HyperShellConfig config, Session session, Path runDir, String runId, long refreshMillis) {
        this.config = config
        this.session = session
        this.runDir = runDir
        this.runId = runId
        this.refreshMillis = refreshMillis
    }

    // ---------------------------------------------------------------------------------------------
    // Submission

    /** Queue a task for the next batch; the worker calls back `onSubmitted` or `onSubmitFailed`. */
    void enqueue(HyperShellTaskHandler handler) {
        final error = startError
        if( error != null ) {
            handler.onSubmitFailed(error)
            return
        }
        ensureWorker()
        submissions.add(handler)
    }

    /** Take a task back before it is sent. True if it had not been sent yet. */
    boolean withdraw(HyperShellTaskHandler handler) {
        return submissions.remove(handler)
    }

    /** Ask HyperShell to cancel a task, in the next batch of cancellations. */
    void cancel(String id) {
        cancellations.add(id)
        ensureWorker()
    }

    private synchronized void ensureWorker() {
        if( worker != null || terminated )
            return
        worker = new Thread({ work() } as Runnable, 'nf-hypershell-submitter')
        worker.daemon = true
        worker.start()
    }

    private void work() {
        while( !terminated ) {
            try {
                final first = submissions.poll(200, TimeUnit.MILLISECONDS)
                if( first == null ) {
                    if( started )
                        flushCancellations()
                    continue
                }
                // Let a burst of submissions gather into one request.
                Thread.sleep(100)
                final List<HyperShellTaskHandler> batch = [first]
                submissions.drainTo(batch, config.submitBatchSize - 1)
                if( !started && !startRuntime(batch) )
                    continue
                flushCancellations()
                submitBatch(batch)
            }
            catch( InterruptedException ignored ) {
                Thread.currentThread().interrupt()
                return
            }
            catch( Throwable t ) {
                log.error "[HYPERSHELL] Unexpected error in the submitter: ${t.message}", t
            }
        }
    }

    private void submitBatch(List<HyperShellTaskHandler> batch) {
        final live = batch.findAll { HyperShellTaskHandler handler -> !handler.isKillRequested() }
        if( !live )
            return
        if( !session.canSubmitTasks() ) {
            log.debug "[HYPERSHELL] Session is terminating; ${live.size()} task(s) not submitted"
            return
        }
        final records = live.collect { HyperShellTaskHandler handler -> handler.request() }
        Throwable failure = null
        long delay = 1000
        for( int attempt = 1; attempt <= 6; attempt++ ) {
            try {
                final result = bridge.call('submit', [tasks: records], 120_000)
                final ids = result.ids as List<String>
                if( ids == null || ids.size() != live.size() )
                    throw new BridgeException('internal', "the bridge returned ${ids?.size()} ids for ${live.size()} tasks")
                for( int i = 0; i < live.size(); i++ ) {
                    inflight.add(ids[i])
                    live[i].onSubmitted(ids[i])
                }
                log.debug "[HYPERSHELL] Submitted ${live.size()} task(s)"
                return
            }
            catch( BridgeException e ) {
                failure = e
                if( !e.isTransient() || terminated || attempt == 6 )
                    break
                log.warn "[HYPERSHELL] Submitting ${live.size()} task(s) failed (${e.message}); retrying in ${delay / 1000} s"
                Thread.sleep(delay)
                delay = Math.min(delay * 2, 30_000L)
            }
        }
        log.error "[HYPERSHELL] Cannot submit ${live.size()} task(s): ${failure.message}"
        live.each { HyperShellTaskHandler handler -> handler.onSubmitFailed(failure) }
    }

    private void flushCancellations() {
        if( cancellations.isEmpty() )
            return
        final List<String> ids = []
        String id
        while( (id = cancellations.poll()) != null )
            ids << id
        try {
            final result = bridge.call('cancel', [ids: ids])
            log.debug "[HYPERSHELL] Cancelled ${result.cancelled} of ${ids.size()} task(s); in flight: ${(result.in_flight as List)?.size()}"
        }
        catch( BridgeException e ) {
            log.warn "[HYPERSHELL] Cannot cancel ${ids.size()} task(s): ${e.message}"
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Start

    /**
     * Start the bridge and, in managed mode, the cluster. On failure every queued task fails with
     * the reason and the run is aborted: no retry of a task can succeed while HyperShell can't run.
     */
    private boolean startRuntime(List<HyperShellTaskHandler> batch) {
        try {
            final hs = Commands.resolve(config.command)
            final python = config.python ? [config.python] : Commands.interpreterOf(hs)
            Files.createDirectories(runDir)
            final Map<String, String> env
            if( config.isManaged() ) {
                cluster = new ManagedCluster(runDir, hs, config)
                cluster.prepare()
                env = cluster.environment()
            }
            else {
                env = attachedEnvironment()
            }
            final script = runDir.resolve(BRIDGE)
            Files.write(script, bridgeSource().getBytes(StandardCharsets.UTF_8))
            final command = new ArrayList<String>(python)
            command.addAll(['-P', script.toString()])
            bridge = new Bridge(command, env, runDir, runDir.resolve('bridge.log'))
            final hello = bridge.start()
            log.info "[HYPERSHELL] Using HyperShell ${hello.hypershell} (${hello.provider} database ${hello.database}); " +
                     "run tag nf_run:${runId}"
            if( cluster != null )
                cluster.start(config.port ?: freePort())
            started = true
            return true
        }
        catch( Throwable t ) {
            final String reason = t instanceof BridgeException ? "HyperShell cannot be used: ${t.message}".toString() : (t.message ?: t.toString())
            final error = new AbortOperationException(reason)
            startError = error
            log.error "[HYPERSHELL] ${reason}"
            batch.each { HyperShellTaskHandler handler -> handler.onSubmitFailed(error) }
            final List<HyperShellTaskHandler> rest = []
            submissions.drainTo(rest)
            rest.each { HyperShellTaskHandler handler -> handler.onSubmitFailed(error) }
            abort(error)
            return false
        }
    }

    private Map<String, String> attachedEnvironment() {
        final result = new LinkedHashMap<String, String>(System.getenv())
        if( config.site )
            result.put('HYPERSHELL_SITE', config.site)
        if( config.configFile )
            result.put('HYPERSHELL_CONFIG_FILE', config.configFile)
        return result
    }

    @PackageScope
    static String bridgeSource() {
        final stream = HyperShellService.getResourceAsStream('/org/hypershell/nextflow/bridge.py')
        if( stream == null )
            throw new IllegalStateException('bridge.py is missing from the plugin')
        return stream.withCloseable { it.getText('UTF-8') }
    }

    private static int freePort() {
        new ServerSocket(0).withCloseable { ServerSocket socket -> return socket.localPort }
    }

    // ---------------------------------------------------------------------------------------------
    // Status

    /** The last known row of task `id`, refreshing first if it is due; null if not known (yet). */
    Map row(String id) {
        refreshIfDue()
        return rows.get(id)
    }

    /** True if the last refresh found no row for `id` at all. */
    boolean isMissing(String id) {
        return missing.contains(id)
    }

    /** False while the bridge cannot be reached: rows may be stale, and handlers fall back to files. */
    boolean isAvailable() {
        return available
    }

    /** Stop tracking a task that has completed. */
    void forget(String id) {
        inflight.remove(id)
        rows.remove(id)
        missing.remove(id)
    }

    private void refreshIfDue() {
        final now = System.currentTimeMillis()
        if( now - lastRefresh < refreshMillis )
            return
        synchronized( this ) {
            if( System.currentTimeMillis() - lastRefresh < refreshMillis )
                return
            lastRefresh = System.currentTimeMillis()
            checkCluster()
            if( !started || inflight.isEmpty() )
                return
            final ids = new ArrayList<String>(inflight)
            try {
                final result = bridge.call('status', [ids: ids])
                (result.tasks as Map<String, Map>)?.each { String key, Map value -> rows.put(key, value) }
                missing.clear()
                missing.addAll((result.missing ?: []) as List<String>)
                final retries = (result.retries_cancelled ?: 0) as int
                if( retries > 0 )
                    log.warn "[HYPERSHELL] Cancelled ${retries} automatic HyperShell retr${retries == 1 ? 'y' : 'ies'} of " +
                             'Nextflow tasks: Nextflow owns retries, so run attached clusters with --max-retries 0'
                if( !available )
                    log.info '[HYPERSHELL] The bridge is reachable again'
                available = true
            }
            catch( BridgeException e ) {
                available = false
                if( System.currentTimeMillis() - lastWarning > 60_000 ) {
                    lastWarning = System.currentTimeMillis()
                    log.warn "[HYPERSHELL] Cannot read task status (${e.message}); tasks keep running and are " +
                             'checked through their work directories meanwhile'
                }
            }
        }
    }

    private void checkCluster() {
        final failure = cluster?.failure()
        if( failure == null || clusterFailureReported || terminated )
            return
        clusterFailureReported = true
        log.error "[HYPERSHELL] ${failure}"
        abort(new AbortOperationException(failure))
    }

    private void abort(Throwable error) {
        // Not on the monitor's or the submitter's own thread: aborting waits on both.
        final thread = new Thread({ session.abort(error) } as Runnable, 'nf-hypershell-abort')
        thread.daemon = true
        thread.start()
    }

    // ---------------------------------------------------------------------------------------------
    // Shutdown

    /**
     * Called by `Executor.shutdown()`, after Nextflow has killed what it meant to kill. Every
     * unfinished task of this run is cancelled in one request (unless the user asked Nextflow not to
     * cancel jobs); then the managed cluster is stopped and the bridge closed.
     */
    void shutdown() {
        terminated = true
        worker?.interrupt()
        worker?.join(5_000)
        if( started ) {
            // When the run ends, nothing of it still waiting in HyperShell has anyone to report to.
            if( !session.disableJobsCancellation ) {
                try {
                    final result = bridge.call('cancel', [run: runId], 60_000)
                    log.debug "[HYPERSHELL] Cancelled ${result.cancelled} unfinished task(s) of this run"
                }
                catch( BridgeException e ) {
                    log.warn "[HYPERSHELL] Cannot cancel this run's unfinished tasks: ${e.message}"
                }
            }
            else {
                flushCancellations()
            }
        }
        try {
            cluster?.stop(!inflight.isEmpty())
        }
        finally {
            bridge?.close()
        }
    }
}
