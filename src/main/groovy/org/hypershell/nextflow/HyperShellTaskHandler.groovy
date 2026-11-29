// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.exception.ProcessException
import nextflow.executor.BashWrapperBuilder
import nextflow.processor.TaskHandler
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import nextflow.trace.TraceRecord

/**
 * One Nextflow task on HyperShell.
 *
 * The task's row in HyperShell's database says when to look; the work directory says what
 * happened (spec/spike-0.1.0/DESIGN.md, decision 4). A handler never throws from a status check: a check that
 * throws makes Nextflow kill and fail the task, and nothing about a status read is worth that.
 */
@Slf4j(category = 'nextflow.hypershell.HyperShellTaskHandler')
@CompileStatic
class HyperShellTaskHandler extends TaskHandler {

    private final HyperShellExecutor executor
    private final Path exitFile
    private final Path startFile
    private final Path outputFile
    private final Path errorFile
    private final Path killFile
    private final long exitReadTimeoutMillis

    private volatile String hsId
    private volatile boolean killRequested
    private volatile Map lastRow
    private Map<String, Object> requested
    private long completedSince
    private long missingSince
    private final Map<String, Long> lastFallbackCheck = new HashMap<>()

    HyperShellTaskHandler(TaskRun task, HyperShellExecutor executor) {
        super(task)
        this.executor = executor
        this.exitFile = task.workDir.resolve(TaskRun.CMD_EXIT)
        this.startFile = task.workDir.resolve(TaskRun.CMD_START)
        this.outputFile = task.workDir.resolve(TaskRun.CMD_OUTFILE)
        this.errorFile = task.workDir.resolve(TaskRun.CMD_ERRFILE)
        this.killFile = task.workDir.resolve(TaskLaunch.KILL_FILE)
        this.exitReadTimeoutMillis = executor.exitReadTimeout.toMillis()
    }

    /** The HyperShell task id, once submitted. */
    String getHyperShellId() { hsId }

    boolean isKillRequested() { killRequested }

    // ---------------------------------------------------------------------------------------------
    // Launch

    @Override
    void prepareLauncher() {
        final builder = new BashWrapperBuilder(task)
        builder.headerScript = TaskLaunch.header(task.workDir, executor.hyperShellConfig.killPoll)
        builder.build()
    }

    /**
     * Queue the task for the next batch. Its HyperShell request is built here, on the monitor's
     * thread, so a task HyperShell cannot take (a queue no zone serves) fails through Nextflow's
     * error strategy like any other submission failure.
     */
    @Override
    void submit() {
        request()
        executor.service.enqueue(this)
    }

    /** What the bridge's `submit` takes for this task. Built once; also used to explain a resource error. */
    @PackageScope
    synchronized Map<String, Object> request() {
        if( requested != null )
            return requested
        final config = task.config
        final result = new LinkedHashMap<String, Object>()
        result.put('args', TaskLaunch.command(task.workDir))
        result.put('tags', executor.tagsFor(task))
        result.put('zone', executor.zoneFor(task))
        result.put('cores', config.getCpus())
        result.put('memory', config.getMemory()?.toBytes())
        result.put('timeout', TaskLaunch.seconds(config.getTime()))
        requested = result
        return result
    }

    /** Called by the submitter once HyperShell has the task. */
    void onSubmitted(String id) {
        hsId = id
        status = TaskStatus.SUBMITTED
        log.debug "[HYPERSHELL] Task `${task.lazyName()}` submitted > id=${id}; work-dir=${task.workDirStr}"
        if( killRequested )
            requestCancel()
    }

    /** Called by the submitter when the task could not be handed to HyperShell. */
    void onSubmitFailed(Throwable cause) {
        task.error = cause instanceof ProcessException ? cause : new ProcessException(cause.message ?: cause.toString())
        status = TaskStatus.COMPLETED
    }

    // ---------------------------------------------------------------------------------------------
    // Status

    @Override
    boolean checkIfRunning() {
        try {
            if( !isSubmitted() || hsId == null )
                return false
            final service = executor.service
            final row = service.row(hsId)
            if( row != null )
                lastRow = row
            final boolean started
            if( !service.isAvailable() )
                // Rows may be stale while the bridge is down: the work directory decides.
                started = fallbackDue('start') && (Files.exists(startFile) || Files.exists(exitFile))
            else if( row == null )
                // A row that vanished before the task started is settled by the completion check.
                started = service.isMissing(hsId)
            else
                started = row.completed == true || (row.client_id != null && Files.exists(startFile))
            if( started ) {
                status = TaskStatus.RUNNING
                return true
            }
        }
        catch( Throwable t ) {
            log.debug "[HYPERSHELL] Cannot check whether task `${task.lazyName()}` started: ${t.message}"
        }
        return false
    }

    @Override
    boolean checkIfCompleted() {
        if( task.error != null && isCompleted() )
            return true  // submission failed
        if( !isRunning() )
            return false
        try {
            return checkCompleted()
        }
        catch( Throwable t ) {
            log.debug "[HYPERSHELL] Cannot check whether task `${task.lazyName()}` completed: ${t.message}"
            return false
        }
    }

    private boolean checkCompleted() {
        final service = executor.service
        final row = service.row(hsId)
        if( row != null )
            lastRow = row
        final now = System.currentTimeMillis()

        // While the bridge is down every row is stale, so the work directory alone can say a task ended.
        if( !service.isAvailable() ) {
            if( fallbackDue('end') ) {
                final exit = readExitFile()
                if( exit != null )
                    return complete(exit)
            }
            return false
        }

        if( row == null ) {
            if( service.isMissing(hsId) ) {
                missingSince = missingSince ?: now
                if( now - missingSince > exitReadTimeoutMillis ) {
                    final exit = readExitFile()
                    if( exit != null )
                        return complete(exit)
                    return fail("The HyperShell row of this task (${hsId}) disappeared from the database")
                }
            }
            return false
        }
        missingSince = 0

        if( row.completed != true )
            return false

        final hsExit = row.exit_status as Integer
        if( ExitStatus.isSentinel(hsExit) )
            return fail(ExitStatus.explain(hsExit, request()))
        if( hsExit == ExitStatus.CANCELLED && killRequested ) {
            task.aborted = true
            return complete(ExitStatus.UNKNOWN)
        }

        final exit = readExitFile()
        if( exit != null )
            return complete(exit)

        // Complete in HyperShell, but `.exitcode` is not visible yet: give the shared filesystem
        // time to catch up, listing the directory to refresh attribute caches, as grid executors do.
        // A command that failed before Nextflow's wrapper even began (no `.command.begin`: the work
        // directory was not there, `bash` was missing) will never write it, so it gets a short grace.
        completedSince = completedSince ?: now
        refreshDirectory()
        final neverBegan = hsExit != null && hsExit > 0 && !Files.exists(startFile) && !Files.exists(outputFile)
        final grace = ExitStatus.isSignal(hsExit) || neverBegan ? Math.min(30_000L, exitReadTimeoutMillis) : exitReadTimeoutMillis
        if( now - completedSince <= grace )
            return false
        if( neverBegan ) {
            // `exec` makes HyperShell's status the command's own, so it is kept for errorStrategy.
            fail("The task's command exited with status ${hsExit} before Nextflow's wrapper began on " +
                 "${row.client_host ?: 'its HyperShell client'}: ${launchLog()}")
            task.exitStatus = hsExit
            return true
        }
        if( hsExit == ExitStatus.CANCELLED )
            return fail(ExitStatus.explain(hsExit, request()))
        if( ExitStatus.isSignal(hsExit) )
            return complete(ExitStatus.toShell(hsExit))
        return fail("HyperShell reports that the task ended with exit status ${hsExit}, but ${exitFile} " +
                    "was not written within ${executor.exitReadTimeout}")
    }

    private boolean complete(int exit) {
        task.exitStatus = exit
        task.stdout = outputFile
        task.stderr = errorFile
        status = TaskStatus.COMPLETED
        executor.service.forget(hsId)
        return true
    }

    private boolean fail(String message) {
        task.error = new ProcessException(message)
        task.exitStatus = ExitStatus.UNKNOWN
        task.stdout = outputFile
        task.stderr = errorFile
        status = TaskStatus.COMPLETED
        executor.service.forget(hsId)
        return true
    }

    /** The integer in `.exitcode`, or null if it is missing, empty or still being written. */
    @PackageScope
    Integer readExitFile() {
        try {
            final text = new String(Files.readAllBytes(exitFile)).trim()
            return text ? Integer.valueOf(text) : null
        }
        catch( NoSuchFileException ignored ) {
            return null
        }
        catch( NumberFormatException e ) {
            log.debug "[HYPERSHELL] Unexpected content in ${exitFile}: ${e.message}"
            return null
        }
        catch( IOException e ) {
            log.debug "[HYPERSHELL] Cannot read ${exitFile}: ${e.message}"
            return null
        }
    }

    /** The first lines of `.command.log`, where the launch command's own error lands. */
    private String launchLog() {
        try {
            final lines = Files.readAllLines(task.workDir.resolve(TaskRun.CMD_LOG)).findAll { String it -> it.trim() }
            return lines ? lines.take(5).join(' | ') : "${TaskRun.CMD_LOG} is empty"
        }
        catch( IOException e ) {
            return "the work directory or its ${TaskRun.CMD_LOG} cannot be read (${e.message})"
        }
    }

    /** Whether a work-directory check of `kind` (start, end) is due while the bridge is down. */
    private boolean fallbackDue(String kind) {
        final now = System.currentTimeMillis()
        final last = lastFallbackCheck.get(kind) ?: 0L
        if( now - last < Math.max(5_000L, (long) (exitReadTimeoutMillis / 10)) )
            return false
        lastFallbackCheck.put(kind, now)
        return true
    }

    private void refreshDirectory() {
        try {
            Files.newDirectoryStream(task.workDir).withCloseable { it.iterator().hasNext() }
        }
        catch( IOException ignored ) { }
    }

    // ---------------------------------------------------------------------------------------------
    // Kill

    /**
     * Stop the task: take it back if it was never sent, cancel its row so no client starts it,
     * and write `.command.kill` so the wrapper of a task already running stops itself
     * (spec/spike-0.1.0/DESIGN.md, decision 9). Every step is best effort; `kill()` is called at most once.
     */
    @Override
    protected void killTask() {
        killRequested = true
        if( hsId == null ) {
            executor.service.withdraw(this)
            return
        }
        requestCancel()
    }

    private void requestCancel() {
        if( executor.hyperShellConfig.killPoll.toMillis() > 0 ) {
            try {
                Files.write(killFile, new byte[0])
            }
            catch( IOException e ) {
                log.debug "[HYPERSHELL] Cannot write ${killFile}: ${e.message}"
            }
        }
        executor.service.cancel(hsId)
    }

    // ---------------------------------------------------------------------------------------------
    // Trace

    @Override
    TraceRecord getTraceRecord() {
        final trace = super.getTraceRecord()
        trace.put('native_id', hsId)
        final host = lastRow?.client_host
        if( host != null && TraceRecord.FIELDS.containsKey('hostname') )
            trace.put('hostname', host)
        return trace
    }
}
