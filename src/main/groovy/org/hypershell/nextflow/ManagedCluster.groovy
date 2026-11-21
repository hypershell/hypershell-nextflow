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

    private Process process
    private volatile boolean stopping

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
        final builder = new ProcessBuilder(command)
        builder.directory(site.toFile())
        builder.environment().clear()
        builder.environment().putAll(environment())
        builder.redirectInput(ProcessBuilder.Redirect.from(new File('/dev/null')))
        builder.redirectErrorStream(true)
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()))
        process = builder.start()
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
     * Stop the cluster. With work still in flight, drain first: SIGUSR1 asks HyperShell to stop
     * scheduling and tell its clients to leave, and whatever is still running after `stopTimeout`
     * is terminated. With nothing in flight there is nothing to drain (every result is already in
     * the database), so it is terminated at once, saving the seconds a drain takes. Termination
     * takes the whole process tree, so launcher children such as `srun`, and with them their
     * allocations, go too.
     */
    void stop(boolean drain = true) {
        stopping = true
        if( process == null || !process.isAlive() )
            return
        if( drain ) {
            signal(process.pid(), 'USR1')
            if( process.waitFor(config.stopTimeout.toMillis(), TimeUnit.MILLISECONDS) ) {
                log.debug "[HYPERSHELL] Cluster stopped (exit ${process.exitValue()})"
                return
            }
            log.warn "[HYPERSHELL] The cluster did not stop within ${config.stopTimeout}; terminating it and its clients"
        }
        terminate()
    }

    private void terminate() {
        final tree = process.toHandle().descendants().toList()
        tree.each { it.destroy() }
        process.destroy()
        if( !process.waitFor(10, TimeUnit.SECONDS) ) {
            tree.each { it.destroyForcibly() }
            process.destroyForcibly()
        }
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
            if( config.advertise )
                result.addAll(['--advertise', config.advertise])
            result.add("--launcher=/bin/sh ${shellQuote(site.resolve(LAUNCHER).toString())}".toString())
            if( config.isStatic() )
                return result
            result.add("--autoscaling=${config.scaling}".toString())
            result.addAll(['--period', seconds(config.scalingPeriod.toMillis()),
                           '--factor', config.scalingFactor.toString(),
                           '--init-size', config.initClients.toString(),
                           '--min-size', config.minClients.toString(),
                           '--max-size', config.maxClients.toString(),
                           '--timeout', seconds(config.clientIdleTimeout.toMillis())])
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

    private static void signal(long pid, String name) {
        try {
            new ProcessBuilder(['kill', "-${name}".toString(), String.valueOf(pid)]).start().waitFor(5, TimeUnit.SECONDS)
        }
        catch( Exception e ) {
            log.debug "[HYPERSHELL] Cannot send SIG${name} to ${pid}: ${e.message}"
        }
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
