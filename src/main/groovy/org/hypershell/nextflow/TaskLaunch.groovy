// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Path

import groovy.transform.CompileStatic
import nextflow.processor.TaskRun
import nextflow.util.Duration

/**
 * How a Nextflow task becomes a HyperShell task: the command, the wrapper's header, the tags.
 *
 * Kept free of executor state so each rule can be tested on its own.
 */
@CompileStatic
class TaskLaunch {

    /** The file whose appearance asks a running task to stop (spec/spike-0.1.0/DESIGN.md, decision 9). */
    static final String KILL_FILE = '.command.kill'

    /** Tag values HyperShell accepts from JSON: printable, one line, bounded. */
    static final int TAG_VALUE_LIMIT = 120

    /**
     * The HyperShell task's command.
     *
     * HyperShell runs it with `/bin/sh -c`, so `exec` hands the process to Nextflow's wrapper:
     * HyperShell's walltime signals then reach the wrapper, whose trap stops the task tree and
     * writes `.exitcode`. The redirect, outside the `cd`, is what Nextflow reads as `.command.log`
     * on failure, so even a `cd` that fails says why there. Paths are single-quoted: a work
     * directory may hold `$`, a glob or a quote.
     */
    static String command(Path workDir) {
        final dir = quote(workDir.toString())
        final log = quote(workDir.resolve(TaskRun.CMD_LOG).toString())
        return "{ cd ${dir} && exec bash ${TaskRun.CMD_RUN}; } > ${log} 2>&1"
    }

    /**
     * The wrapper's header: where to run, and (unless `killPoll` is zero) a watcher that turns
     * `.command.kill` into a TERM for the wrapper. `$$` is the wrapper's own pid in a subshell too.
     *
     * The watcher starts only for the wrapper's main entry: with tracing on, Nextflow runs
     * `.command.run` again as `nxf_trace`, inside the pipeline that tees the task's output, and a
     * second watcher there would be redundant. It also holds none of the wrapper's descriptors (0 to
     * 9 are closed or sent to /dev/null): a watcher that inherited the pipeline's fd 3 kept `tee`
     * waiting for its end of the pipe, and every traced task ran one `killPoll` longer. It ends
     * within one interval of the wrapper.
     */
    static String header(Path workDir, Duration killPoll) {
        final result = new StringBuilder()
        result << "NXF_CHDIR=${quote(workDir.toString())}\n"
        if( killPoll != null && killPoll.toMillis() > 0 ) {
            final seconds = Math.max(1L, (long) Math.ceil(killPoll.toMillis() / 1000.0d))
            final kill = quote(workDir.resolve(KILL_FILE).toString())
            result << "# nf-hypershell: stop this task when Nextflow writes ${KILL_FILE}\n"
            result << "if [ \"\${1:-nxf_main}\" = nxf_main ]; then\n"
            result << "    ( while kill -0 \$\$ 2>/dev/null; do if [ -e ${kill} ]; then kill -TERM \$\$; break; fi; " +
                      "sleep ${seconds}; done ) </dev/null >/dev/null 2>&1 3>&- 4>&- 5>&- 6>&- 7>&- 8>&- 9>&- &\n"
            result << "fi\n"
        }
        return result.toString()
    }

    /** `text` as one single-quoted shell word: nothing in it is expanded. */
    static String quote(String text) {
        return "'" + text.replace("'", "'\\''") + "'"
    }

    /** A tag value HyperShell will take: control characters dropped, length bounded. */
    static String tagValue(Object value) {
        if( value == null )
            return null
        final text = value.toString().replaceAll(/[\p{Cntrl}]/, ' ').trim()
        return text.length() > TAG_VALUE_LIMIT ? text.substring(0, TAG_VALUE_LIMIT) : text
    }

    /** Seconds for HyperShell's `timeout` column, rounded up; null when there is no limit. */
    static Long seconds(Duration time) {
        if( time == null || time.toMillis() <= 0 )
            return null
        return (long) Math.ceil(time.toMillis() / 1000.0d)
    }
}
