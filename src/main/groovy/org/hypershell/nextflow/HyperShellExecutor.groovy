// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.FileSystems
import java.nio.file.Path
import java.nio.file.Paths

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.util.logging.Slf4j
import nextflow.exception.AbortOperationException
import nextflow.executor.Executor
import nextflow.processor.TaskHandler
import nextflow.processor.TaskMonitor
import nextflow.processor.TaskPollingMonitor
import nextflow.processor.TaskRun
import nextflow.util.Duration
import nextflow.util.ServiceName
import org.pf4j.ExtensionPoint

/**
 * `process.executor = 'hypershell'`: run tasks as HyperShell tasks.
 *
 * The executor is created once per run. It checks the configuration at once, so a mistake stops
 * the run before anything is submitted, and leaves everything that runs (bridge, cluster) to the
 * service, which starts with the first submission.
 */
@Slf4j(category = 'nextflow.hypershell.HyperShellExecutor')
@ServiceName('hypershell')
@CompileStatic
class HyperShellExecutor extends Executor implements ExtensionPoint {

    static final int DEFAULT_QUEUE_SIZE = 1000
    static final Duration DEFAULT_POLL_INTERVAL = Duration.of('1 sec')

    private HyperShellConfig hyperShellConfig
    private HyperShellService service
    private Duration exitReadTimeout
    private final Set<String> warned = Collections.synchronizedSet(new HashSet<String>())

    HyperShellConfig getHyperShellConfig() { hyperShellConfig }

    HyperShellService getService() { service }

    Duration getExitReadTimeout() { exitReadTimeout }

    @Override
    protected void register() {
        hyperShellConfig = new HyperShellConfig(session.config.hypershell as Map ?: Collections.emptyMap())
        if( getWorkDir().fileSystem != FileSystems.default )
            throw new AbortOperationException("The hypershell executor needs a work directory on a shared filesystem; " +
                    "${getWorkDir().toUri()} is not one")
        final timeout = config.getExitReadTimeout(name)
        exitReadTimeout = timeout != null ? timeout : Duration.of('270 sec')
        if( hyperShellConfig.isAttached() && (hyperShellConfig.launcher || hyperShellConfig.zones) )
            log.warn '[HYPERSHELL] hypershell.launcher and hypershell.zones apply to managed clusters only; ' +
                     'in attached mode the site\'s own cluster decides where tasks run'
        final runId = UUID.randomUUID().toString()
        final label = "${session.runName ?: 'run'}_${runId.substring(0, 8)}".toString()
        final pollInterval = config.getPollInterval(name, DEFAULT_POLL_INTERVAL)
        service = new HyperShellService(hyperShellConfig, session, runDirectory(label), runId, label,
                Math.max(250L, (long) (pollInterval.toMillis() / 2)))
        log.debug "[HYPERSHELL] Executor registered > ${hyperShellConfig}"
    }

    @Override
    protected TaskMonitor createTaskMonitor() {
        return TaskPollingMonitor.create(session, config, name, DEFAULT_QUEUE_SIZE, DEFAULT_POLL_INTERVAL)
    }

    @Override
    TaskHandler createTaskHandler(TaskRun task) {
        return new HyperShellTaskHandler(task, this)
    }

    @Override
    void shutdown() {
        service?.shutdown()
    }

    /**
     * Where the run's own files go: the managed site, or (attached) just the bridge and its log.
     * Named for the run so a person can find it, and made unique so two runs never share one.
     */
    private Path runDirectory(String label) {
        if( hyperShellConfig.isManaged() && hyperShellConfig.site )
            return Paths.get(hyperShellConfig.site).toAbsolutePath()
        return getWorkDir().resolve('.hypershell').resolve(label).toAbsolutePath()
    }

    // ---------------------------------------------------------------------------------------------
    // Per-task rules, here because they depend on the run

    /**
     * The tags every task carries (spec/spike-0.1.0/DESIGN.md, decision 11). `nf` names the owner:
     * the Nextflow session, which `-resume` keeps, so a resumed run can find its predecessor's leftovers and
     * anyone can tell a Nextflow task (`hs list -t nf`) from the rest of a shared site.
     */
    @PackageScope
    Map<String, Object> tagsFor(TaskRun task) {
        final tags = new LinkedHashMap<String, Object>()
        tags.put('nf', session.uniqueId?.toString())
        tags.put('nf_run', service.runId)
        tags.put('nf_run_name', TaskLaunch.tagValue(session.runName))
        tags.put('nf_process', TaskLaunch.tagValue(task.processor?.name))
        tags.put('nf_name', TaskLaunch.tagValue(task.name))
        tags.put('nf_hash', task.hash?.toString())
        tags.put('nf_attempt', task.config.getAttempt())
        return tags.findAll { it.value != null } as Map<String, Object>
    }

    /**
     * The HyperShell zone of a task: its `queue`. A managed cluster with local clients, or with
     * static scaling, serves only the default zone, so there the queue is ignored (with a warning,
     * once per process).
     */
    @PackageScope
    String zoneFor(TaskRun task) {
        final queue = task.config.queue as String
        final process = task.processor?.name ?: task.name
        if( task.config.getAccelerator() && !queue )
            warnOnce("accelerator:${process}", "[HYPERSHELL] Process `${process}` asks for an accelerator but names no " +
                    'queue; HyperShell routes GPU work by zone, so give it a queue served by GPU clients')
        if( hyperShellConfig.isAttached() )
            return queue ?: null
        if( !hyperShellConfig.isZoned() ) {
            if( queue )
                warnOnce("queue:${process}", "[HYPERSHELL] Process `${process}` names queue '${queue}', but this " +
                        "run's clients serve one zone (${hyperShellConfig.isRemote() ? 'static scaling' : 'local clients'}), " +
                        'so the queue is ignored')
            return null
        }
        if( queue && hyperShellConfig.launcherFor(queue) == null )
            throw new AbortOperationException("Process `${process}` names queue '${queue}', but hypershell.zones has " +
                    "no launcher for it and hypershell.launcher is not set")
        if( !queue && hyperShellConfig.launcher == null )
            throw new AbortOperationException("Process `${process}` names no queue, and only hypershell.zones " +
                    "(${hyperShellConfig.zones.keySet().join(', ')}) have launchers: set hypershell.launcher or " +
                    'give the process one of those queues')
        return queue ?: null
    }

    private void warnOnce(String key, String message) {
        if( warned.add(key) )
            log.warn message
    }
}
