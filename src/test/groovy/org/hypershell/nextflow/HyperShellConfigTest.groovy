// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import nextflow.exception.AbortOperationException
import nextflow.util.Duration
import nextflow.util.MemoryUnit
import spock.lang.Specification
import spock.lang.Unroll

class HyperShellConfigTest extends Specification {

    def 'defaults make a managed cluster of local clients'() {
        when:
        def config = new HyperShellConfig([:])

        then:
        config.isManaged()
        !config.isRemote()
        config.command == 'hs'
        config.maxClients == 4
        config.minClients == 0
        config.initClients == 0
        config.clientThreads == 0
        config.scaling == 'dynamic'
        config.scalingPeriod == Duration.of('10s')
        config.clientIdleTimeout == Duration.of('5m')
        config.killPoll == Duration.of('10s')
        config.stopTimeout == Duration.of('30s')
        config.serverPoll == Duration.of('1s')
        config.submitBatchSize == 500
        config.port == 0
        !config.monitor
        config.zones.isEmpty()
    }

    def 'a null map is the defaults'() {
        expect:
        new HyperShellConfig(null).isManaged()
    }

    def 'values are read and typed'() {
        when:
        def config = new HyperShellConfig(
                mode: 'attached', command: '/opt/hs', python: '/opt/python', site: '/s', configFile: '/c.toml',
                launcher: '  srun -n1  ', maxClients: 16, minClients: 1, initClients: 2, scaling: 'fixed',
                scalingPeriod: '30s', scalingFactor: 2, clientThreads: 8, clientCores: 32, clientMemory: '64 GB',
                clientIdleTimeout: Duration.of('1m'), bind: '0.0.0.0', port: 50001,
                monitor: true, killPoll: '5s', stopTimeout: '1m', serverPoll: '2s', submitBatchSize: 100)

        then:
        config.isAttached()
        config.launcher == 'srun -n1'
        config.maxClients == 16
        config.scalingFactor == 2.0d
        config.clientMemory == MemoryUnit.of('64 GB')
        config.clientIdleTimeout == Duration.of('1m')
        config.killPoll == Duration.of('5s')
        config.port == 50001
        config.monitor
    }

    def 'zero is a value, not a default'() {
        when:
        def config = new HyperShellConfig(killPoll: '0s', clientThreads: 0, port: 0)

        then:
        config.killPoll.toMillis() == 0
    }

    @Unroll
    def 'refuses #opts'() {
        when:
        new HyperShellConfig(opts)

        then:
        def error = thrown(AbortOperationException)
        error.message.contains(text)

        where:
        opts                                         | text
        [mode: 'remote']                             | "'managed' or 'attached'"
        [scaling: 'eager']                           | "'dynamic', 'fixed' or 'static'"
        [scaling: 'static']                          | 'needs hypershell.launcher'
        [scaling: 'static', launcher: 'srun', zones: [gpu: [launcher: 'x']]] | 'cannot serve hypershell.zones'
        [maxClients: 0]                              | 'maxClients must be at least 1'
        [minClients: 5]                              | 'minClients must be between'
        [initClients: -1]                            | 'initClients must be between'
        [clientThreads: -1]                          | 'clientThreads'
        [clientCores: 0]                             | 'clientCores'
        [port: 70000]                                | 'port'
        [submitBatchSize: 0]                         | 'submitBatchSize'
        [zones: 'gpu']                               | 'block of named zones'
        [zones: [gpu: 'srun']]                       | 'hypershell.zones.gpu must be a block'
        [zones: [gpu: [:]]]                          | 'needs a launcher'
        [launcher: 'srun', zones: ['g p u': [:]]]    | 'letters, digits'
        [mode: 'attached', database: '/x.db']        | 'for managed runs'
        [database: '/x.db', configFile: '/c.toml']   | 'that file names it'
    }

    def 'zones route to their own launcher, else the default'() {
        when:
        def config = new HyperShellConfig(launcher: 'srun -p {zone}', zones: [gpu: [launcher: 'srun -p gpu']])

        then:
        config.isRemote()
        config.launcherFor('gpu') == 'srun -p gpu'
        config.launcherFor('himem') == 'srun -p {zone}'
        config.launcherFor(null) == 'srun -p {zone}'
    }

    def 'zones alone make the cluster remote, with no default launcher'() {
        when:
        def config = new HyperShellConfig(zones: [gpu: [launcher: 'srun -p gpu']])

        then:
        config.isRemote()
        config.launcherFor('gpu') == 'srun -p gpu'
        config.launcherFor('cpu') == null
    }
}
