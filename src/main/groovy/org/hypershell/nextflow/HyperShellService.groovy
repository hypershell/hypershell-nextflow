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
import nextflow.exception.ProcessException

/**
 * Everything one run shares: the bridge, the managed cluster, the submission queue and the
 * status of every task in flight.
 *
 * Nothing starts until the first task is submitted, so a run whose tasks are all cached never
 * starts a cluster. Submissions and cancellations go out from one worker thread in batches
 * (spec/spike-0.1.0/DESIGN.md, decision 2). Status is refreshed on the monitor's thread, at most once per
 * `refreshMillis`, in one request for every task in flight (decision 3). A failed refresh keeps
 * the last known rows and reports `available == false`; handlers then wait or fall back to the
 * work directory, and never fail a task over it.
 */
@Slf4j(category = 'nextflow.hypershell.HyperShellService')
@CompileStatic
class HyperShellService {

    static final String BRIDGE = 'bridge.py'

    /** Quick failed launches in a row, in a zone that never worked, before the run is stopped. */
    static final int MAX_LAUNCH_FAILURES = 5

    final HyperShellConfig config
    final Session session
    final Path runDir
    final String runId

    /** The run's name for people and files: `<runName>_<first 8 of runId>`. */
    final String runLabel
    final long refreshMillis

    private final LinkedBlockingQueue<HyperShellTaskHandler> submissions = new LinkedBlockingQueue<>()
    private final ConcurrentLinkedQueue<String> cancellations = new ConcurrentLinkedQueue<>()
    private final Set<String> inflight = ConcurrentHashMap.<String>newKeySet()
    private final Map<String, Map> rows = new ConcurrentHashMap<>()
    private final Set<String> missing = ConcurrentHashMap.<String>newKeySet()

    private Bridge bridge
    private ManagedCluster cluster
    private volatile Thread worker
    private final Object workerLock = new Object()
    private volatile boolean started
    private volatile boolean terminated
    private volatile Throwable startError
    private volatile long lastRefresh
    private volatile boolean available = true
    private volatile long lastWarning
    private volatile boolean clusterFailureReported
    private volatile boolean bridgeFailureReported
    private final Map<String, Integer> launchFailures = new HashMap<>()
    private final Set<String> zonesThatWorked = new HashSet<>()
    private volatile long lastLaunchCheck

    HyperShellService(HyperShellConfig config, Session session, Path runDir, String runId, String runLabel,
                      long refreshMillis) {
        this.config = config
        this.session = session
        this.runDir = runDir
        this.runId = runId
        this.runLabel = runLabel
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

    private void ensureWorker() {
        if( worker != null || terminated )
            return
        // Its own lock: `refreshIfDue` holds the service's across a status request, and Nextflow's
        // submitter thread must never wait on that to queue a task.
        synchronized( workerLock ) {
            if( worker != null || terminated )
                return
            worker = new Thread({ work() } as Runnable, 'nf-hypershell-submitter')
            worker.daemon = true
            worker.start()
        }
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
                final List<HyperShellTaskHandler> batch = [first]
                try {
                    // Let a burst of submissions gather into one request.
                    Thread.sleep(100)
                    submissions.drainTo(batch, config.submitBatchSize - 1)
                    if( startError != null ) {
                        // Queued while the start was failing: the same reason applies.
                        failAll(batch, startError)
                        continue
                    }
                    if( !started && !startRuntime(batch) )
                        continue
                    flushCancellations()
                    submitBatch(batch)
                }
                catch( InterruptedException e ) {
                    // Shutting down with a batch in hand: every handler handed over gets an answer.
                    failAll(batch, new ProcessException('The run ended before the task could be submitted to HyperShell'))
                    throw e
                }
                catch( Throwable t ) {
                    // Whatever went wrong, no handler handed over may be left without an answer:
                    // one stuck in NEW holds Nextflow's monitor open forever.
                    log.error "[HYPERSHELL] Unexpected error submitting ${batch.size()} task(s): ${t.message}", t
                    failAll(batch, t)
                }
            }
            catch( InterruptedException ignored ) {
                Thread.currentThread().interrupt()
                break
            }
            catch( Throwable t ) {
                log.error "[HYPERSHELL] Unexpected error in the submitter: ${t.message}", t
            }
        }
        // Whatever is still queued when the worker ends gets its answer too.
        final List<HyperShellTaskHandler> left = []
        submissions.drainTo(left)
        failAll(left, new ProcessException('The run ended before the task could be submitted to HyperShell'))
    }

    /**
     * Send one batch. Every handler in it gets exactly one answer, `onSubmitted` or
     * `onSubmitFailed`: Nextflow already counts it as running, and only an answer lets it finish.
     * A task is submitted even when the session no longer starts new tasks (`errorStrategy
     * 'finish'`): it was handed over before that, and Nextflow waits for it. Only an aborted run
     * fails the batch instead. The request carries a batch token, so a retry after a lost
     * response returns the rows the first attempt wrote rather than writing them again.
     */
    private void submitBatch(List<HyperShellTaskHandler> batch) {
        final killed = batch.findAll { HyperShellTaskHandler handler -> handler.isKillRequested() }
        failAll(killed, new ProcessException('The task was stopped before it was submitted to HyperShell'))
        final live = batch.findAll { HyperShellTaskHandler handler -> !handler.isKillRequested() }
        if( !live )
            return
        if( session.isAborted() ) {
            failAll(live, new ProcessException('The run was aborted before the task was submitted to HyperShell'))
            return
        }
        final records = live.collect { HyperShellTaskHandler handler -> handler.request() }
        final token = UUID.randomUUID().toString()
        Throwable failure = null
        long delay = 1000
        for( int attempt = 1; attempt <= 6; attempt++ ) {
            try {
                // Only a retry can find its batch already written (a lost response), so only a retry looks.
                final result = bridge.call('submit', [tasks: records, batch: token, replay: attempt > 1], 120_000)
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
        failAll(live, failure)
    }

    private static void failAll(List<HyperShellTaskHandler> handlers, Throwable cause) {
        for( HyperShellTaskHandler handler : handlers ) {
            if( handler.hyperShellId == null )
                handler.onSubmitFailed(cause)
        }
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
                cluster = new ManagedCluster(runDir, hs, config, python, null, runLabel)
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
            log.debug "[HYPERSHELL] Using HyperShell ${hello.hypershell} (${hello.provider} database ${hello.database}); " +
                     "run tag nf_run:${runId}"
            if( cluster != null )
                cluster.start(config.port ?: freePort())
            else
                sweepSession()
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

    /**
     * In attached mode, cancel what an earlier run of this session left unfinished. A resumed run
     * reruns those tasks in new work directories, so the old rows would only duplicate the work;
     * a run killed outright (SIGKILL, out of memory) never got to cancel them itself. A managed
     * run's database is new, so there is nothing to sweep. Never fatal.
     */
    private void sweepSession() {
        final owner = session.uniqueId?.toString()
        if( owner == null )
            return
        try {
            final result = bridge.call('cancel', [owner: owner, keep_run: runId], 120_000)
            final count = (result.cancelled ?: 0) as int
            if( count > 0 )
                log.warn "[HYPERSHELL] Cancelled ${count} unfinished task(s) an earlier run of this session left in " +
                         "HyperShell (tag nf:${owner}); Nextflow runs them again as needed"
        }
        catch( BridgeException e ) {
            log.warn "[HYPERSHELL] Cannot sweep an earlier run's unfinished tasks: ${e.message}"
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
                final gone = (result.missing ?: []) as List<String>
                missing.clear()
                missing.addAll(gone)
                gone.each { String id -> rows.remove(id) }  // a row seen before is no proof it still exists
                final retries = (result.retries_cancelled ?: 0) as int
                if( retries > 0 )
                    log.warn "[HYPERSHELL] Cancelled ${retries} automatic HyperShell retr${retries == 1 ? 'y' : 'ies'} of " +
                             'Nextflow tasks: Nextflow owns retries, so run attached clusters with --max-retries 0'
                if( !available )
                    log.warn '[HYPERSHELL] The bridge is reachable again'
                available = true
            }
            catch( BridgeException e ) {
                available = false
                if( !e.isTransient() && !bridgeFailureReported ) {
                    // HyperShell itself can no longer be used (a restart found the wrong version or a
                    // broken configuration): nothing in flight can be followed, so stop the run.
                    bridgeFailureReported = true
                    log.error "[HYPERSHELL] Cannot follow this run's tasks any more: ${e.message}"
                    abort(new AbortOperationException("HyperShell cannot be used: ${e.message}".toString()))
                    return
                }
                if( System.currentTimeMillis() - lastWarning > 60_000 ) {
                    lastWarning = System.currentTimeMillis()
                    log.warn "[HYPERSHELL] Cannot read task status (${e.message}); tasks keep running and are " +
                             'checked through their work directories meanwhile'
                }
            }
        }
    }

    private void checkCluster() {
        if( cluster == null || clusterFailureReported || terminated )
            return
        final failure = cluster.failure() ?: launchFailure()
        if( failure == null )
            return
        clusterFailureReported = true
        log.error "[HYPERSHELL] ${failure}"
        abort(new AbortOperationException(failure))
    }

    /**
     * A launcher that cannot start clients leaves tasks waiting forever: HyperShell 2.9.0a8 logs a
     * failed launch and tries again, every scaling period, without end. `launch.sh` reports each
     * launch's end (zone, status, seconds) to the cluster's log, and this reads those reports.
     * - With static scaling there is one launch for the whole run; if it ends while tasks are in
     *   flight, no client will ever serve them again.
     * - Otherwise a zone fails when `MAX_LAUNCH_FAILURES` launches in a row ended non-zero within a
     *   minute and none of its launches ever ran longer: a zone that worked before (a launch that
     *   lived) is having a transient problem, and a client still waiting in a batch queue has not
     *   ended at all. Zones are counted apart, so a broken GPU zone is found behind a working CPU one.
     */
    private String launchFailure() {
        final now = System.currentTimeMillis()
        if( now - lastLaunchCheck < 5_000 )
            return null
        lastLaunchCheck = now
        for( ManagedCluster.LaunchExit exit : cluster.newLaunchExits() ) {
            final quick = exit.status != 0 && exit.seconds < 60
            if( exit.status != 0 )
                log.warn "[HYPERSHELL] A client launch for zone '${exit.zone}' ended with status ${exit.status} after " +
                         "${exit.seconds} s -- see ${cluster.logFile}"
            if( config.isStatic() && !inflight.isEmpty() )
                return "The launcher that started this run's clients ended (status ${exit.status} after ${exit.seconds} s), " +
                       "so no task can run. Check hypershell.launcher. Last lines of ${cluster.logFile}:\n" +
                       ManagedCluster.tail(cluster.logFile, 15)
            if( !quick ) {
                zonesThatWorked.add(exit.zone)
                launchFailures.remove(exit.zone)
                continue
            }
            final count = (launchFailures.get(exit.zone) ?: 0) + 1
            launchFailures.put(exit.zone, count)
            if( count >= MAX_LAUNCH_FAILURES && !zonesThatWorked.contains(exit.zone) )
                return "${count} client launches in a row for zone '${exit.zone}' failed within a minute, so its tasks " +
                       "cannot run. Check ${exit.zone == 'default' ? 'hypershell.launcher' : "the launcher for zone '${exit.zone}'"}: " +
                       "it must start the client it is given and stay in the foreground for the client's life. " +
                       "Last lines of ${cluster.logFile}:\n" + ManagedCluster.tail(cluster.logFile, 15)
        }
        return null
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
