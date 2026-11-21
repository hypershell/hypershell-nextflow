// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import groovy.transform.CompileStatic
import nextflow.plugin.BasePlugin
import org.pf4j.PluginWrapper

/**
 * The plugin's entry point. Nextflow finds the executor and the configuration scope through
 * `extensions.idx`; nothing needs to happen at start.
 */
@CompileStatic
class HyperShellPlugin extends BasePlugin {

    HyperShellPlugin(PluginWrapper wrapper) {
        super(wrapper)
    }
}
