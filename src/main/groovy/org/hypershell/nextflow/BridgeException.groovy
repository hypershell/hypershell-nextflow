// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import groovy.transform.CompileStatic

/**
 * A failure reported by, or about, the bridge.
 *
 * `kind` is the bridge's own classification (`request`, `version`, `config`, `database`,
 * `internal`) or `unavailable` when the process could not be reached. Only `database` and
 * `unavailable` are worth retrying: the others will fail the same way again.
 */
@CompileStatic
class BridgeException extends RuntimeException {

    final String kind

    BridgeException(String kind, String message) {
        super(message)
        this.kind = kind
    }

    boolean isTransient() {
        return kind in ['database', 'unavailable']
    }
}
