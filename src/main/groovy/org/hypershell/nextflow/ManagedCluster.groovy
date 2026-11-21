// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.TimeUnit

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j

/**
 * The `hs cluster` a managed run starts and stops (DESIGN.md, decision 10).
 *
 * It lives in the run's own site directory: a configuration file only it and the bridge read, a
 * SQLite database, the TLS certificate HyperShell generates there for launched clients to find,
 * the launcher script and the cluster's log.
 */
@Slf4j
@CompileStatic
class ManagedCluster {

    static final String CONFIG = 'config.toml'
    static final String DATABASE = 'task.db'
    static final String LAUNCHER = 'launch.sh'
    static final String LOG = 'cluster.log'

    final Path site
    final Path hs
    final HyperShellConfig config

    /**
     * Runs the cluster in a process group of its own and ends that group when its standard input
     * closes (TERM, then KILL after five seconds): when the plugin stops the cluster, and equally when the JVM dies without stopping it
     * (SIGKILL, an out-of-memory kill, Nextflow's third Ctrl-C). So a run's cluster, its launcher
     * children (`srun`, and with them their allocations) and its local tasks never outlive Nextflow.
     * It ignores SIGINT, as the cluster's group never sees it: a Ctrl-C reaches Nextflow, which then
     * stops the cluster in order. The handler is a no-op rather than an ignore, so children (and
     * the tasks they run) keep the default disposition and HyperShell's walltime SIGINT works.
     */
    static final String WATCHDOG = '''\
        trap ':' INT
        exec 3<&0
        set -m
        "$@" </dev/null 3<&- &
        child=$!
        (
            while read -r _ <&3; do :; done
            kill -TERM -- -$child 2>/dev/null
            for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 -- -$child 2>/dev/null || exit 0; sleep 0.5; done
            kill -KILL -- -$child 2>/dev/null
        ) &
        # A trapped signal ends `wait` early (status 128+N), so wait again until the child is gone.
        while :; do
            wait $child
            status=$?
            kill -0 $child 2>/dev/null || exit $status
        done
        '''.stripIndent()

    private static final java.util.regex.Pattern LAUNCH_FAILED = ~/Autoscale client \(\d+\) exited with status (-?\d+)/

    private Process process
    private Writer watchdogInput
    private volatile boolean stopping
    private long logOffset

    ManagedCluster(Path site, Path hs, HyperShellConfig config) {
        this.site = site
        this.hs = hs
        this.config = config
    }

    /** The configuration file the cluster and the bridge share (the user's, if they named one). */
    Path getConfigFile() {
        return config.configFile ? Path.of(config.configFile).toAbsolutePath() : site.resolve(CONFIG)
    }

    Path getLogFile() { site.resolve(LOG) }

    /**
     * The environment of the cluster and the bridge: Nextflow's own, without any `HYPERSHELL_*`
     * a user's shell may carry (it would outrank the run's configuration), plus the run's site.
     */
    Map<String, String> environment(Map<String, String> base = System.getenv()) {
        final result = new LinkedHashMap<String, String>()
        base.each { String key, String value -> if( !key.startsWith('HYPERSHELL_') ) result.put(key, value) }
        result.put('HYPERSHELL_SITE', site.toString())
        result.put('HYPERSHELL_CONFIG_FILE', configFile.toString())
        return result
    }

    /** Write the run's configuration and launcher. Called before the bridge or the cluster starts. */
    void prepare() {
        if( Files.exists(site.resolve(DATABASE)) )
            throw new nextflow.exception.AbortOperationException("The HyperShell site ${site} already holds a database " +
                    "(${DATABASE}) from an earlier run; a new cluster would re-run that run's unfinished tasks. " +
                    'Remove it, or set hypershell.site to a new directory')
        Files.createDirectories(site)
        if( !config.configFile )
            write(site.resolve(CONFIG), renderConfig(site), false)
        if( config.isRemote() )
            write(site.resolve(LAUNCHER), renderLauncher(config), true)
    }

    void start(int port) {
        final command = command(port)
        log.info "[HYPERSHELL] Starting a HyperShell cluster for this run in ${site}"
        log.debug "[HYPERSHELL] Cluster command: ${command.join(' ')}"
        final wrapped = ['/bin/bash', '-c', WATCHDOG, 'nf-hypershell-cluster'] + command
        final builder = new ProcessBuilder(wrapped)
        builder.directory(site.toFile())
        builder.environment().clear()
        builder.environment().putAll(environment())
        builder.redirectInput(ProcessBuilder.Redirect.PIPE)
        builder.redirectErrorStream(true)
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()))
        process = builder.start()
        watchdogInput = new OutputStreamWriter(process.outputStream)
    }

    boolean isAlive() {
        return process != null && process.isAlive()
    }

    /** Null while the cluster runs (or is being stopped); otherwise why it is gone. */
    String failure() {
        if( process == null || stopping || process.isAlive() )
            return null
        return "The HyperShell cluster for this run exited with status ${process.exitValue()}. " +
               "Last lines of ${logFile}:\n${tail(logFile, 20)}"
    }

    /**
     * Stop the cluster. With tasks still in flight (an abort), first give their wrappers one kill
     * interval to see `.command.kill` and stop themselves cleanly, writing `.exitcode`. Then close
     * the watchdog's input, which terminates the cluster's whole process group (and kills what is
     * left five seconds later). There is no drain: HyperShell 2.9.0a8's autoscaling cluster does not
     * finish one on SIGUSR1, and by now Nextflow has nothing left for it to do.
     */
    void stop(boolean inFlight = false) {
        stopping = true
        if( process == null || !process.isAlive() )
            return
        if( inFlight && config.killPoll.toMillis() > 0 ) {
            final grace = Math.min(config.killPoll.toMillis() + 2_000L, config.stopTimeout.toMillis())
            log.debug "[HYPERSHELL] Giving running tasks ${grace} ms to stop before the cluster is terminated"
            sleep(grace)
        }
        terminate()
    }

    private void terminate() {
        final tree = process.toHandle().descendants().toList()
        try {
            watchdogInput?.close()
        }
        catch( IOException ignored ) { }
        if( process.waitFor(Math.max(10_000L, config.stopTimeout.toMillis()), TimeUnit.MILLISECONDS) ) {
            log.debug "[HYPERSHELL] Cluster stopped (exit ${process.exitValue()})"
            return
        }
        log.warn "[HYPERSHELL] The cluster did not stop; killing it and its clients"
        tree.each { it.destroyForcibly() }
        process.destroyForcibly()
    }

    /** Lines the cluster logged since the last call about client launches that exited non-zero. */
    List<String> newLaunchFailures() {
        final List<String> result = []
        try {
            final file = logFile.toFile()
            if( !file.exists() || file.length() <= logOffset )
                return result
            new RandomAccessFile(file, 'r').withCloseable { RandomAccessFile reader ->
                reader.seek(logOffset)
                String line
                while( (line = reader.readLine()) != null ) {
                    final match = LAUNCH_FAILED.matcher(line)
                    if( match.find() && match.group(1) != '0' )
                        result << line
                }
                logOffset = reader.filePointer
            }
        }
        catch( IOException e ) {
            log.debug "[HYPERSHELL] Cannot read ${logFile}: ${e.message}"
        }
        return result
    }

    @PackageScope
    List<String> command(int port) {
        final result = [hs.toString(), 'cluster', '--forever', '--max-retries', '0',
                        '--poll', seconds(config.serverPoll.toMillis()),
                        '--num-threads', config.clientThreads.toString(), '--port', port.toString(),
                        '--bundlesize', config.bundleSize.toString(),
                        '--bundlewait', seconds(config.bundleWait.toMillis())]
        if( config.clientCores != null )
            result.addAll(['--client-cores', config.clientCores.toString()])
        if( config.clientMemory != null )
            result.addAll(['--client-memory', config.clientMemory.toBytes().toString()])
        if( config.monitor )
            result.add('--monitor')
        if( config.isRemote() ) {
            result.addAll(['--bind', config.bind ?: '0.0.0.0'])
            result.add("--launcher=/bin/sh ${shellQuote(site.resolve(LAUNCHER).toString())}".toString())
            if( config.isStatic() )
                return result
            result.add("--autoscaling=${config.scaling}".toString())
            result.addAll(['--period', seconds(config.scalingPeriod.toMillis()),
                           '--factor', config.scalingFactor.toString(),
                           '--init-size', config.initClients.toString(),
                           '--min-size', config.minClients.toString(),
                           '--max-size', config.maxClients.toString()])
            if( config.clientIdleTimeout.toMillis() > 0 )
                result.addAll(['--timeout', seconds(config.clientIdleTimeout.toMillis())])
        }
        else {
            result.addAll(['--bind', config.bind ?: 'localhost'])
        }
        return result
    }

    @PackageScope
    static String renderConfig(Path site) {
        return """\
            # Written by nf-hypershell. This run's cluster and bridge read only this file
            # (HYPERSHELL_CONFIG_FILE), so no user or system configuration changes the run.

            [database]
            provider = "sqlite"
            file = ${tomlString(site.resolve(DATABASE).toString())}
            """.stripIndent()
    }

    /**
     * The launcher HyperShell runs once per client, with the client's command line as arguments
     * and the client's zone in `HYPERSHELL_ZONE`. A zone with a launcher of its own uses it; any
     * other uses `hypershell.launcher`, with `{zone}` standing for the zone's name.
     */
    @PackageScope
    static String renderLauncher(HyperShellConfig config) {
        final result = new StringBuilder()
        result << '#!/bin/sh\n'
        result << '# Written by nf-hypershell: start one HyperShell client for the zone in $HYPERSHELL_ZONE.\n'
        result << '# HyperShell passes the client\'s command line as the arguments.\n'
        result << 'case "${HYPERSHELL_ZONE:-}" in\n'
        config.zones?.each { String name, ZoneOpts zone ->
            if( zone.launcher )
                result << "    ${shellQuote(name)}) exec ${withZone(zone.launcher)} \"\$@\" ;;\n"
        }
        if( config.launcher )
            result << "    *) exec ${withZone(config.launcher)} \"\$@\" ;;\n"
        else
            result << '    *) echo "nf-hypershell: no launcher for zone \'${HYPERSHELL_ZONE:-}\'" >&2; exit 64 ;;\n'
        result << 'esac\n'
        return result.toString()
    }

    private static String withZone(String launcher) {
        return launcher.replace('{zone}', '"${HYPERSHELL_ZONE:-}"')
    }

    @PackageScope
    static String shellQuote(String text) {
        return "'" + text.replace("'", "'\\''") + "'"
    }

    private static String tomlString(String text) {
        return '"' + text.replace('\\', '\\\\').replace('"', '\\"') + '"'
    }

    private static String seconds(long millis) {
        return String.valueOf(Math.max(1L, (long) Math.ceil(millis / 1000.0d)))
    }

    private static void write(Path path, String text, boolean executable) {
        Files.write(path, text.getBytes(StandardCharsets.UTF_8))
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(executable ? 'rwx------' : 'rw-------'))
        }
        catch( UnsupportedOperationException ignored ) { }
    }

    static String tail(Path file, int count) {
        try {
            final lines = Files.readAllLines(file, StandardCharsets.UTF_8)
            return lines.takeRight(count).join('\n')
        }
        catch( Exception e ) {
            return "(cannot read it: ${e.message})"
        }
    }
}
