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
 * The `hs cluster` a managed run starts and stops (spec/spike-0.1.0/DESIGN.md, decision 10).
 *
 * It lives in the run's own site directory: a configuration file only it and the bridge read, the
 * TLS certificate HyperShell generates there for launched clients to find, the launcher script and
 * the cluster's log. Its SQLite database is apart from them, in HyperShell's user library, where
 * HyperShell keeps its own: on the home filesystem, not the parallel one a work directory is
 * usually on (spec/spike-0.1.0/DESIGN.md, decision 14).
 */
@Slf4j(category = 'nextflow.hypershell.ManagedCluster')
@CompileStatic
class ManagedCluster {

    static final String CONFIG = 'config.toml'
    static final String LAUNCHER = 'launch.sh'
    static final String LOG = 'cluster.log'

    final Path site
    final Path hs
    final List<String> python
    final HyperShellConfig config

    /** The run's SQLite file: `hypershell.database`, else `<library>/nextflow/<runName>_<id>.db`. */
    final Path database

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

    /**
     * Runs `hs` with SIGINT back at its default. A process started with SIGINT ignored (as
     * `nextflow -bg` starts the JVM) passes that on, bash cannot undo it, and the tasks would then
     * ignore HyperShell's first walltime signal. Python can.
     */
    static final String RESET_SIGINT =
            'import os, signal, sys; signal.signal(signal.SIGINT, signal.SIG_DFL); os.execv(sys.argv[1], sys.argv[1:])'

    /** The line `launch.sh` writes (to the cluster's log) when a launcher ends. */
    static final java.util.regex.Pattern LAUNCH_EXIT = ~/nf-hypershell: launcher exited zone=(\S*) status=(-?\d+) seconds=(\d+)/

    /** One ended launch, as `launch.sh` reported it. */
    @groovy.transform.Immutable
    static class LaunchExit {
        String zone
        int status
        long seconds
    }

    private Process process
    private Writer watchdogInput
    private volatile boolean stopping
    private long logOffset

    /**
     * @param library HyperShell's user library (tests give a temporary one)
     * @param label the run's `<runName>_<id>`, which names its database; always the run's own, so
     *     two runs never share a file, even when both set the same `hypershell.site`
     */
    ManagedCluster(Path site, Path hs, HyperShellConfig config, List<String> python = [], Path library = null,
                   String label = null) {
        this.site = site
        this.hs = hs
        this.python = python
        this.config = config
        this.database = config.database
                ? expandHome(config.database).toAbsolutePath()
                : (library ?: userLibrary()).resolve('nextflow').resolve("${label ?: site.fileName}.db".toString())
    }

    /** The user's home as HyperShell sees it: `$HOME`, as Python's `expanduser` reads it. */
    static String home() {
        return System.getenv('HOME') ?: System.getProperty('user.home')
    }

    /**
     * HyperShell's user library (`hypershell.core.platform`): where a user's `main.db` lives when
     * no site is set. HyperShell run as root uses a system library instead; the plugin keeps a
     * root run's databases under root's home all the same.
     */
    static Path userLibrary(String home = home(), String os = System.getProperty('os.name')) {
        return os?.toLowerCase()?.contains('mac')
                ? Path.of(home, 'Library', 'HyperShell')
                : Path.of(home, '.hypershell', 'lib')
    }

    /** `path` with a leading `~/` (or a bare `~`) read as the user's home, as a shell would. */
    static Path expandHome(String path, String home = home()) {
        if( path == '~' )
            return Path.of(home)
        return path.startsWith('~/') ? Path.of(home, path.substring(2)) : Path.of(path)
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
        Files.createDirectories(site)
        if( !config.configFile ) {
            // Claim the file atomically: two runs can never both pass this point with one database,
            // and SQLite takes an empty file as a new database.
            Files.createDirectories(database.parent)
            try {
                Files.createFile(database)
            }
            catch( java.nio.file.FileAlreadyExistsException ignored ) {
                throw new nextflow.exception.AbortOperationException("The HyperShell database ${database} already exists; " +
                        "a new cluster would re-run another run's unfinished tasks. Set hypershell.database to a new file")
            }
            write(site.resolve(CONFIG), renderConfig(database), false)
        }
        if( config.isRemote() )
            write(site.resolve(LAUNCHER), renderLauncher(config), true)
    }

    void start(int port) {
        final command = command(port)
        log.debug "[HYPERSHELL] Starting a HyperShell cluster for this run in ${site}"
        log.debug "[HYPERSHELL] Cluster command: ${command.join(' ')}"
        final List<String> wrapped = ['/bin/bash', '-c', WATCHDOG, 'nf-hypershell-cluster']
        if( python )
            wrapped.addAll(python + ['-c', RESET_SIGINT])
        wrapped.addAll(command)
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
        if( process == null )
            return
        if( !process.isAlive() ) {
            // The cluster ended on its own; the rest of its group (launched `srun`s) may not have.
            closeWatchdog()
            return
        }
        if( inFlight && config.killPoll.toMillis() > 0 ) {
            final grace = Math.min(config.killPoll.toMillis() + 2_000L, config.stopTimeout.toMillis())
            log.debug "[HYPERSHELL] Giving running tasks ${grace} ms to stop before the cluster is terminated"
            sleep(grace)
        }
        terminate()
    }

    private void closeWatchdog() {
        try {
            watchdogInput?.close()
        }
        catch( IOException ignored ) { }
    }

    private void terminate() {
        final tree = process.toHandle().descendants().toList()
        closeWatchdog()
        if( process.waitFor(Math.max(10_000L, config.stopTimeout.toMillis()), TimeUnit.MILLISECONDS) ) {
            log.debug "[HYPERSHELL] Cluster stopped (exit ${process.exitValue()})"
            return
        }
        log.warn "[HYPERSHELL] The cluster did not stop; killing it and its clients"
        tree.each { it.destroyForcibly() }
        process.destroyForcibly()
    }

    /** The launches `launch.sh` reported ending since the last call. */
    List<LaunchExit> newLaunchExits() {
        final List<LaunchExit> result = []
        try {
            final file = logFile.toFile()
            if( !file.exists() || file.length() <= logOffset )
                return result
            new RandomAccessFile(file, 'r').withCloseable { RandomAccessFile reader ->
                reader.seek(logOffset)
                String line
                while( (line = reader.readLine()) != null ) {
                    final match = LAUNCH_EXIT.matcher(line)
                    if( match.find() )
                        result << new LaunchExit(match.group(1), match.group(2) as int, match.group(3) as long)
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

    /** The run's HyperShell configuration: its own SQLite database, with HyperShell's defaults. */
    @PackageScope
    static String renderConfig(Path database) {
        return """\
            # Written by nf-hypershell. This run's cluster and bridge read only this file
            # (HYPERSHELL_CONFIG_FILE), so no user or system configuration changes the run.

            [database]
            provider = "sqlite"
            file = ${tomlString(database.toString())}
            """.stripIndent()
    }

    /**
     * The launcher HyperShell runs once per client (once for all of them, with static scaling), with
     * the client's command line as arguments and the client's zone in `HYPERSHELL_ZONE`. A zone with
     * a launcher of its own uses it; any other uses `hypershell.launcher`, with `{zone}` standing for
     * the zone's name. The launcher is not exec'd: when it ends, the script reports its zone, status
     * and run time to the cluster's log, which is how the plugin tells a launcher that cannot start
     * clients (HyperShell 2.9.0a8 only retries it) from one that ran and finished. On teardown the
     * whole group is terminated, the script included, so nothing is reported then.
     */
    @PackageScope
    static String renderLauncher(HyperShellConfig config) {
        final result = new StringBuilder()
        result << '#!/bin/sh\n'
        result << '# Written by nf-hypershell: start a HyperShell client for the zone in $HYPERSHELL_ZONE.\n'
        result << '# HyperShell passes the client\'s command line as the arguments.\n'
        result << 'zone="${HYPERSHELL_ZONE:-}"\n'
        result << 'started=$(date +%s)\n'
        if( !config.isStatic() ) {
            // Outside static scaling each client is an allocation of its own. When Nextflow itself
            // runs in a Slurm job, that job's variables would make `srun` a step of it, or fail
            // ("cpus-per-task set by two different environment variables", Gautschi, job 19044718).
            result << '# Each client is a job of its own, even when Nextflow runs inside one: drop that job\'s settings.\n'
            result << 'for name in $(env | sed -n \'s/^\\(SLURM_[A-Za-z0-9_]*\\)=.*/\\1/p\'); do unset "$name"; done\n'
        }
        result << 'case "$zone" in\n'
        config.zones?.each { String name, ZoneOpts zone ->
            if( zone.launcher )
                result << "    ${shellQuote(name)}) ${withZone(zone.launcher)} \"\$@\" ;;\n"
        }
        if( config.launcher )
            result << "    *) ${withZone(config.launcher)} \"\$@\" ;;\n"
        else
            result << '    *) echo "nf-hypershell: no launcher for zone \'$zone\'" >&2; (exit 64) ;;\n'
        result << 'esac\n'
        result << 'status=$?\n'
        result << 'echo "nf-hypershell: launcher exited zone=${zone:-default} status=$status seconds=$(( $(date +%s) - started ))" >&2\n'
        result << 'exit $status\n'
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
