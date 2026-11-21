// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import groovy.transform.CompileStatic
import groovy.transform.ToString
import nextflow.config.spec.ConfigOption
import nextflow.config.spec.ConfigScope
import nextflow.config.spec.PlaceholderName
import nextflow.config.spec.ScopeName
import nextflow.exception.AbortOperationException
import nextflow.script.dsl.Description
import nextflow.util.Duration
import nextflow.util.MemoryUnit

/**
 * The `hypershell` configuration scope.
 *
 * Every option has a default that makes `process.executor = 'hypershell'` work on its own: a
 * managed cluster of local clients on the machine running Nextflow. Setting `launcher` turns the
 * same cluster into autoscaled clients on a batch system. Values are checked once, when the
 * executor starts, and a bad value stops the run before anything is submitted.
 */
@ScopeName('hypershell')
@Description('''
    The `hypershell` scope configures the nf-hypershell executor, which runs tasks on HyperShell.
''')
@ToString(includeNames = true, includePackage = false, ignoreNulls = true)
@CompileStatic
class HyperShellConfig implements ConfigScope {

    static final String MANAGED = 'managed'
    static final String ATTACHED = 'attached'

    @ConfigOption
    @Description('''
        `managed` (default): start a HyperShell cluster for this run and stop it when the run ends.
        `attached`: submit to a HyperShell site that is already running a cluster (`hs cluster --forever`).
    ''')
    final String mode

    @ConfigOption
    @Description('''
        The HyperShell command (default: `hs`, found on the `PATH`).
    ''')
    final String command

    @ConfigOption
    @Description('''
        The Python interpreter that has HyperShell installed (default: the one named by the `hs` command's first line).
    ''')
    final String python

    @ConfigOption
    @Description('''
        Attached mode: the HyperShell site to use (sets `HYPERSHELL_SITE`). Managed mode: the directory for the
        run's site (default: `<workDir>/.hypershell/<runName>_<id>`), which must be on a filesystem the clients share.
    ''')
    final String site

    @ConfigOption
    @Description('''
        A HyperShell configuration file to use instead of the one the plugin writes (managed) or the site's own
        files (attached). Sets `HYPERSHELL_CONFIG_FILE`.
    ''')
    final String configFile

    @ConfigOption
    @Description('''
        Managed mode: the SQLite file that holds the run's tasks (default: `nextflow/<runName>_<id>.db` in
        HyperShell's user library, `~/.hypershell/lib` on Linux, `~/Library/HyperShell` on macOS). It is read and
        written only on the machine running Nextflow; keep it off scratch.
    ''')
    final String database

    @ConfigOption
    @Description('''
        Managed mode: the command that starts one client on a compute resource, e.g.
        `srun -A myacct -p cpu -N1 -n1 --exclusive -t 4:00:00`. `{zone}` is replaced by the zone (the task's
        `queue`). Without a launcher, clients run on the machine running Nextflow.
    ''')
    final String launcher

    @PlaceholderName('<name>')
    @Description('''
        Managed mode: settings for the zone `<name>`, which serves tasks whose `queue` is `<name>`.
    ''')
    final Map<String, ZoneOpts> zones

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: the most clients per zone (default: 4).
    ''')
    final Integer maxClients

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: the fewest clients kept for the default zone (default: 0).
    ''')
    final Integer minClients

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: clients started at once for the default zone (default: 0).
    ''')
    final Integer initClients

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: `dynamic` (default) grows each zone with its backlog; `fixed` keeps
        `maxClients` per zone while it has work; `static` runs the launcher once to start every client together
        (e.g. `srun --ntasks-per-node=1` inside one allocation), with no autoscaling and no zones.
    ''')
    final String scaling

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: how often each zone may add a client (default: `10s`).
    ''')
    final Duration scalingPeriod

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: the dynamic policy's scaling factor (default: 1).
    ''')
    final Double scalingFactor

    @ConfigOption
    @Description('''
        Managed mode: tasks each client runs at once; 0 means one per core (default: 0).
    ''')
    final Integer clientThreads

    @ConfigOption
    @Description('''
        Managed mode: cores each client offers to tasks (default: all of the node's).
    ''')
    final Integer clientCores

    @ConfigOption
    @Description('''
        Managed mode: memory each client offers to tasks (default: all of the node's).
    ''')
    final MemoryUnit clientMemory

    @ConfigOption
    @Description('''
        Managed mode, with a launcher: a client with no work for this long exits and frees its allocation
        (default: `5m`; `0` keeps clients until the run ends).
    ''')
    final Duration clientIdleTimeout

    @ConfigOption
    @Description('''
        Managed mode: the address the server binds (default: `localhost`, or `0.0.0.0` with a launcher). Launched
        clients dial this host by its name (`HOSTNAME`), so with a launcher keep an address that name reaches.
    ''')
    final String bind

    @ConfigOption
    @Description('''
        Managed mode: the server's port (default: a free port).
    ''')
    final Integer port

    @ConfigOption
    @Description('''
        Managed mode: record each task's peak cores and memory in HyperShell (default: `false`).
    ''')
    final Boolean monitor

    @ConfigOption
    @Description('''
        How often a running task checks whether Nextflow asked to stop it (default: `10s`; `0` turns the check off).
    ''')
    final Duration killPoll

    @ConfigOption
    @Description('''
        Managed mode: how long a draining cluster may take to stop before it is terminated (default: `30s`).
    ''')
    final Duration stopTimeout

    @ConfigOption
    @Description('''
        Managed mode: how often the server looks for new tasks when idle (default: `1s`).
    ''')
    final Duration serverPoll

    @ConfigOption
    @Description('''
        The most tasks submitted in one request (default: 500).
    ''')
    final Integer submitBatchSize

    @ConfigOption
    @Description('''
        Managed mode: tasks the server stages, and a client returns results for, at a time (default: 1).
    ''')
    final Integer bundleSize

    @ConfigOption
    @Description('''
        Managed mode: the longest a client holds finished results before returning them (default: `5s`).
    ''')
    final Duration bundleWait

    /* required by config scope -- do not remove */
    HyperShellConfig() {}

    HyperShellConfig(Map opts) {
        opts = opts ?: Collections.emptyMap()
        mode = given(opts.mode, MANAGED) as String
        command = (opts.command ?: 'hs') as String
        python = opts.python as String
        site = opts.site as String
        configFile = opts.configFile as String
        database = (opts.database as String)?.trim() ?: null
        launcher = (opts.launcher as String)?.trim() ?: null
        zones = parseZones(opts.zones)
        maxClients = given(opts.maxClients, 4) as Integer
        minClients = given(opts.minClients, 0) as Integer
        initClients = given(opts.initClients, 0) as Integer
        scaling = (opts.scaling ?: 'dynamic') as String
        scalingPeriod = duration(opts.scalingPeriod, '10s')
        scalingFactor = given(opts.scalingFactor, 1) as Double
        clientThreads = given(opts.clientThreads, 0) as Integer
        clientCores = opts.clientCores as Integer
        clientMemory = opts.clientMemory == null ? null : (opts.clientMemory instanceof MemoryUnit
                ? opts.clientMemory as MemoryUnit : MemoryUnit.of(opts.clientMemory.toString()))
        clientIdleTimeout = duration(opts.clientIdleTimeout, '5m')
        bind = opts.bind as String
        port = given(opts.port, 0) as Integer
        monitor = opts.monitor as Boolean ?: false
        killPoll = duration(opts.killPoll, '10s')
        stopTimeout = duration(opts.stopTimeout, '30s')
        serverPoll = duration(opts.serverPoll, '1s')
        submitBatchSize = given(opts.submitBatchSize, 500) as Integer
        bundleSize = given(opts.bundleSize, 1) as Integer
        bundleWait = duration(opts.bundleWait, '5s')
        validate()
    }

    boolean isManaged() { mode == MANAGED }

    /** True when the launcher starts every client in one call, without autoscaling. */
    boolean isStatic() { scaling == 'static' }

    boolean isAttached() { mode == ATTACHED }

    /** True when clients are launched onto other machines. */
    boolean isRemote() { launcher != null || zones }

    /** True when each Nextflow queue gets clients of its own (autoscaled zones). */
    boolean isZoned() { isRemote() && !isStatic() }

    /** The launcher for `zone`: its own, else the default one, else null (no launcher). */
    String launcherFor(String zone) {
        return zone && zones?.get(zone)?.launcher ? zones[zone].launcher : launcher
    }

    private void validate() {
        if( mode !in [MANAGED, ATTACHED] )
            fail("hypershell.mode must be 'managed' or 'attached', not '${mode}'")
        if( scaling !in ['dynamic', 'fixed', 'static'] )
            fail("hypershell.scaling must be 'dynamic', 'fixed' or 'static', not '${scaling}'")
        if( database && mode == ATTACHED )
            fail('hypershell.database is for managed runs; an attached site\'s own configuration names its database')
        if( database && configFile )
            fail('hypershell.database names the database in the configuration the plugin writes; with hypershell.configFile, ' +
                 'that file names it')
        if( scaling == 'static' && launcher == null )
            fail("hypershell.scaling = 'static' needs hypershell.launcher: the command that starts every client")
        if( scaling == 'static' && zones )
            fail("hypershell.scaling = 'static' starts one set of clients for the default zone; it cannot serve hypershell.zones")
        if( maxClients < 1 )
            fail("hypershell.maxClients must be at least 1, not ${maxClients}")
        if( minClients < 0 || minClients > maxClients )
            fail("hypershell.minClients must be between 0 and maxClients (${maxClients}), not ${minClients}")
        if( initClients < 0 || initClients > maxClients )
            fail("hypershell.initClients must be between 0 and maxClients (${maxClients}), not ${initClients}")
        if( clientThreads < 0 )
            fail("hypershell.clientThreads must be 0 (one per core) or more, not ${clientThreads}")
        if( clientCores != null && clientCores < 1 )
            fail("hypershell.clientCores must be at least 1, not ${clientCores}")
        if( port < 0 || port > 65535 )
            fail("hypershell.port must be a TCP port number, not ${port}")
        if( submitBatchSize < 1 )
            fail("hypershell.submitBatchSize must be at least 1, not ${submitBatchSize}")
        if( bundleSize < 1 )
            fail("hypershell.bundleSize must be at least 1, not ${bundleSize}")
        if( scalingPeriod.toMillis() <= 0 )
            fail('hypershell.scalingPeriod must be greater than zero')
        if( zones && launcher == null && zones.values().any { it.launcher == null } )
            fail('every hypershell.zones entry needs a launcher when hypershell.launcher is not set')
        if( zones?.keySet()?.any { !(it ==~ /[A-Za-z0-9_.+-]{1,120}/) } )
            fail('hypershell.zones names may use letters, digits and _ . + - only')
    }

    private static Map<String, ZoneOpts> parseZones(Object value) {
        if( value == null )
            return Collections.emptyMap()
        if( !(value instanceof Map) )
            fail('hypershell.zones must be a block of named zones, e.g. zones { gpu { launcher = \'...\' } }')
        final result = new LinkedHashMap<String, ZoneOpts>()
        for( Map.Entry entry : (value as Map).entrySet() ) {
            if( !(entry.value instanceof Map) )
                fail("hypershell.zones.${entry.key} must be a block, e.g. ${entry.key} { launcher = '...' }")
            result.put(entry.key as String, new ZoneOpts(entry.value as Map))
        }
        return result
    }

    private static Object given(Object value, Object defValue) {
        return value == null ? defValue : value
    }

    private static Duration duration(Object value, String defValue) {
        if( value == null )
            return Duration.of(defValue)
        return value instanceof Duration ? value as Duration : Duration.of(value.toString())
    }

    private static void fail(String message) {
        throw new AbortOperationException(message)
    }
}
