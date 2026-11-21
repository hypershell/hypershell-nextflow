// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import groovy.transform.CompileStatic
import groovy.transform.ToString
import nextflow.config.spec.ConfigOption
import nextflow.config.spec.ConfigScope
import nextflow.script.dsl.Description

/**
 * Settings for one zone of a managed cluster: `hypershell.zones.<name>`.
 *
 * A zone is HyperShell's unit of routing and scaling. Tasks whose `queue` names the zone go only
 * to clients started for it, and HyperShell grows each zone's clients with that zone's backlog.
 */
@ToString(includeNames = true, includePackage = false, ignoreNulls = true)
@CompileStatic
class ZoneOpts implements ConfigScope {

    @ConfigOption
    @Description('''
        The command that starts one client for this zone, e.g. `srun -A myacct -p gpu --gpus-per-node=1 -N1 -n1`.
    ''')
    final String launcher

    /* required by config scope -- do not remove */
    ZoneOpts() {}

    ZoneOpts(Map opts) {
        launcher = (opts.launcher as String)?.trim() ?: null
    }
}
