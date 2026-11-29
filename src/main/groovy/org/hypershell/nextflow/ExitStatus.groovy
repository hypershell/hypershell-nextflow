// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import groovy.transform.CompileStatic

/**
 * What HyperShell's `exit_status` means for Nextflow (spec/spike-0.1.0/DESIGN.md, decision 5).
 *
 * HyperShell records a process's own exit code as is, a death by signal N as `-N`, and its own
 * conditions as sentinels below -1000. None of the negative values may ever reach Nextflow as
 * success, and a signal death becomes `128 + N`, the shell's convention, so the retry rules
 * pipelines already have for Slurm (`exitStatus in 130..145`) apply unchanged.
 */
@CompileStatic
class ExitStatus {

    static final int CANCELLED = -1
    static final int TEMPLATE_ERROR = -1001
    static final int RESOURCE_ERROR = -1002

    /** Nextflow's "terminated for an unknown reason". */
    static final int UNKNOWN = Integer.MAX_VALUE

    /** HyperShell's own conditions: the task's command never ran, so there will be no `.exitcode`. */
    static boolean isSentinel(Integer status) {
        return status != null && status <= -1000
    }

    /** A death by signal, as HyperShell records it (`-1` is ambiguous: cancel or SIGHUP). */
    static boolean isSignal(Integer status) {
        return status != null && status < 0 && status > -1000
    }

    /** The exit status a shell would report for a task HyperShell recorded as `status`. */
    static int toShell(int status) {
        if( status >= 0 )
            return status
        if( isSignal(status) )
            return 128 + (-status)
        return UNKNOWN
    }

    /** Why HyperShell ended a task without running it, for the error Nextflow shows. */
    static String explain(int status, Map<String, Object> request) {
        switch( status ) {
            case TEMPLATE_ERROR:
                return 'HyperShell could not expand the command template of this task (exit status -1001); ' +
                       'check the template of the client that took it'
            case RESOURCE_ERROR:
                final asked = []
                if( request?.cores )
                    asked << "${request.cores} cores"
                if( request?.memory )
                    asked << "${request.memory} bytes of memory"
                final zone = request?.zone ? "zone '${request.zone}'" : 'the default zone'
                return "The task asks for ${asked ? asked.join(' and ') : 'more resources'} but the HyperShell " +
                       "client in ${zone} that took it offers less (exit status -1002); lower the process's " +
                       'cpus/memory or raise hypershell.clientCores/clientMemory and the launcher\'s allocation'
            case CANCELLED:
                return 'The task was cancelled in HyperShell outside Nextflow (or its client was killed by SIGHUP)'
            default:
                return "HyperShell ended the task with status ${status}"
        }
    }
}
