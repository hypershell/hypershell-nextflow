// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import spock.lang.Specification
import spock.lang.Unroll

class ExitStatusTest extends Specification {

    @Unroll
    def 'HyperShell status #status is #shell to a shell'() {
        expect:
        ExitStatus.toShell(status) == shell

        where:
        status | shell
        0      | 0
        1      | 1
        137    | 137
        -2     | 130    // SIGINT: HyperShell's first walltime signal
        -9     | 137
        -15    | 143
        -1     | 129    // cancel or SIGHUP; the handler decides which
        -1001  | Integer.MAX_VALUE
        -1002  | Integer.MAX_VALUE
    }

    def 'no negative status is ever success'() {
        expect:
        (-1..-64).every { ExitStatus.toShell(it) != 0 }
        ExitStatus.toShell(-1001) != 0
    }

    def 'sentinels and signals are told apart'() {
        expect:
        ExitStatus.isSentinel(-1001)
        ExitStatus.isSentinel(-1002)
        !ExitStatus.isSentinel(-9)
        !ExitStatus.isSentinel(null)
        ExitStatus.isSignal(-9)
        ExitStatus.isSignal(-1)
        !ExitStatus.isSignal(0)
        !ExitStatus.isSignal(-1002)
        !ExitStatus.isSignal(null)
    }

    def 'a resource error says what was asked and where'() {
        when:
        def text = ExitStatus.explain(-1002, [cores: 8, memory: 1024, zone: 'himem'])

        then:
        text.contains('8 cores')
        text.contains('1024 bytes')
        text.contains("zone 'himem'")
        text.contains('-1002')
    }

    def 'a resource error in the default zone says so'() {
        expect:
        ExitStatus.explain(-1002, [cores: 2]).contains('the default zone')
    }

    def 'template errors and outside cancels are named'() {
        expect:
        ExitStatus.explain(-1001, [:]).contains('template')
        ExitStatus.explain(-1, [:]).contains('outside Nextflow')
    }
}
