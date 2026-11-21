// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.attribute.PosixFilePermissions

import spock.lang.Specification

class ManagedClusterTest extends Specification {

    def 'local clients: a forever cluster without retries, bound to localhost'() {
        given:
        def cluster = new ManagedCluster(Paths.get('/site'), Paths.get('/bin/hs'), new HyperShellConfig([:]))

        when:
        def command = cluster.command(50123)

        then:
        command.take(3) == ['/bin/hs', 'cluster', '--forever']
        command.join(' ').contains('--max-retries 0')
        command.join(' ').contains('--poll 1')
        command.join(' ').contains('--num-threads 0')
        command.join(' ').contains('--port 50123')
        command.join(' ').contains('--bind localhost')
        !command.any { it.startsWith('--launcher') }
        !command.contains('--autoscaling')
    }

    def 'a launcher: per-zone autoscaling through the run\'s launch script'() {
        given:
        def config = new HyperShellConfig(launcher: 'srun -n1', maxClients: 8, clientCores: 16, clientMemory: '1 GB',
                monitor: true, scaling: 'fixed', clientIdleTimeout: '90s')
        def cluster = new ManagedCluster(Paths.get('/my site'), Paths.get('/bin/hs'), config)

        when:
        def command = cluster.command(50001)
        def line = command.join(' ')

        then:
        command.contains("--launcher=/bin/sh '/my site/launch.sh'".toString())
        command.contains('--autoscaling=fixed')
        line.contains('--bind 0.0.0.0')
        line.contains('--max-size 8')
        line.contains('--init-size 0')
        line.contains('--min-size 0')
        line.contains('--period 10')
        line.contains('--timeout 90')
        line.contains('--client-cores 16')
        line.contains("--client-memory ${1024L * 1024 * 1024}")
        command.contains('--monitor')
    }

    def 'static scaling: the launcher runs once, without autoscaling'() {
        given:
        def config = new HyperShellConfig(launcher: 'srun --ntasks-per-node=1 --overlap', scaling: 'static')

        when:
        def command = new ManagedCluster(Paths.get('/site'), Paths.get('/bin/hs'), config).command(50001)

        then:
        command.contains("--launcher=/bin/sh '/site/launch.sh'".toString())
        !command.any { it.startsWith('--autoscaling') }
        !command.contains('--max-size')
        command.join(' ').contains('--bind 0.0.0.0')
    }

    def 'the launch script dispatches on the zone'() {
        given:
        def config = new HyperShellConfig(launcher: 'srun -p {zone} -n1', zones: [gpu: [launcher: 'srun -p gpu --gpus 1']])

        when:
        def script = ManagedCluster.renderLauncher(config)

        then:
        script.startsWith('#!/bin/sh\n')
        script.contains("'gpu') srun -p gpu --gpus 1 \"\$@\" ;;")
        script.contains('*) srun -p "${HYPERSHELL_ZONE:-}" -n1 "$@" ;;')
        script.contains('nf-hypershell: launcher exited zone=${zone:-default} status=$status')
    }

    def 'the launch script refuses a zone with no launcher'() {
        when:
        def script = ManagedCluster.renderLauncher(new HyperShellConfig(zones: [gpu: [launcher: 'srun -p gpu']]))

        then:
        script.contains('*) echo "nf-hypershell: no launcher for zone')
        script.contains('(exit 64)')
    }

    def 'the launch script runs the client it is given'() {
        given:
        Path site = Files.createTempDirectory('nfhs')
        def config = new HyperShellConfig(launcher: 'env NF_ZONE={zone}', zones: [gpu: [launcher: 'env NF_GPU=1']])
        new ManagedCluster(site, Paths.get('/bin/hs'), config).prepare()
        def run = { String zone ->
            def builder = new ProcessBuilder('/bin/sh', site.resolve('launch.sh').toString(), 'sh', '-c', 'echo "$NF_ZONE$NF_GPU"')
            builder.environment().put('HYPERSHELL_ZONE', zone)
            def process = builder.start()
            def out = process.inputStream.text.trim()
            process.waitFor()
            return out
        }

        expect:
        run('gpu') == '1'
        run('cpu') == 'cpu'
    }

    def 'the run configuration names its own database, in write-ahead-log mode'() {
        when:
        def text = ManagedCluster.renderConfig(Paths.get('/site "x"'))

        then:
        text.contains('[database]')
        text.contains('provider = "sqlite"')
        text.contains('file = "/site \\"x\\"/task.db"')
        text.contains('[database.pragmas]\njournal_mode = "WAL"\nsynchronous = "NORMAL"\n')
    }

    def 'prepare writes the configuration privately, and the launcher only when there is one'() {
        given:
        Path site = Files.createTempDirectory('nfhs').resolve('run')

        when:
        new ManagedCluster(site, Paths.get('/bin/hs'), new HyperShellConfig([:])).prepare()

        then:
        Files.exists(site.resolve('config.toml'))
        Files.getPosixFilePermissions(site.resolve('config.toml')) == PosixFilePermissions.fromString('rw-------')
        !Files.exists(site.resolve('launch.sh'))
    }

    def 'a user configuration file is used instead, and not written'() {
        given:
        Path site = Files.createTempDirectory('nfhs')
        def cluster = new ManagedCluster(site, Paths.get('/bin/hs'), new HyperShellConfig(configFile: '/etc/hs.toml'))

        when:
        cluster.prepare()

        then:
        cluster.configFile == Paths.get('/etc/hs.toml')
        !Files.exists(site.resolve('config.toml'))
    }

    def 'the environment drops inherited HyperShell settings and names the run\'s site'() {
        given:
        def cluster = new ManagedCluster(Paths.get('/site'), Paths.get('/bin/hs'), new HyperShellConfig([:]))

        when:
        def env = cluster.environment([PATH: '/bin', HYPERSHELL_DATABASE_PROVIDER: 'postgres', HYPERSHELL_SERVER_AUTH: 'x'])

        then:
        env == [PATH: '/bin', HYPERSHELL_SITE: '/site', HYPERSHELL_CONFIG_FILE: '/site/config.toml']
    }

    private static List<Long> pidsOf(String marker) {
        def ps = new ProcessBuilder('pgrep', '-f', marker).start()
        def out = ps.inputStream.text
        ps.waitFor()
        return out.readLines().findAll { it.trim() }.collect { it.trim() as long }
    }

    @spock.lang.Timeout(60)
    def 'the watchdog ends the whole cluster group when its input closes, and survives SIGINT'() {
        given: 'a stand-in cluster with a child of its own, as hs cluster has srun or task children'
        def marker = "nfhs-watchdog-${UUID.randomUUID()}"
        def builder = new ProcessBuilder(['/bin/bash', '-c', ManagedCluster.WATCHDOG, 'nf-hypershell-cluster',
                                          '/bin/sh', '-c', "sleep 300 # ${marker}-child & sleep 300 # ${marker}".toString()])
        builder.redirectInput(ProcessBuilder.Redirect.PIPE)
        def process = builder.start()
        def input = process.outputStream
        sleep 1000

        expect:
        pidsOf(marker).size() >= 2

        when: 'Ctrl-C at the terminal'
        new ProcessBuilder('kill', '-INT', process.pid().toString()).start().waitFor()
        sleep 500

        then:
        process.isAlive()
        pidsOf(marker).size() >= 2

        when: 'the JVM closes the pipe (or dies)'
        input.close()
        def ended = process.waitFor(15, java.util.concurrent.TimeUnit.SECONDS)
        sleep 1500

        then:
        ended
        pidsOf(marker).isEmpty()

        cleanup:
        process?.destroyForcibly()
        pidsOf(marker).each { new ProcessBuilder('kill', '-9', it.toString()).start().waitFor() }
    }

    def 'the launch script reports each launch\'s end, which is read once'() {
        given:
        Path site = Files.createTempDirectory('nfhs')
        def config = new HyperShellConfig(launcher: 'env', zones: [gpu: [launcher: 'false']])
        def cluster = new ManagedCluster(site, Paths.get('/bin/hs'), config)
        cluster.prepare()
        def launch = { String zone ->
            def builder = new ProcessBuilder('/bin/sh', site.resolve('launch.sh').toString(), 'true')
            builder.environment().put('HYPERSHELL_ZONE', zone)
            builder.redirectErrorStream(true)
            builder.redirectOutput(ProcessBuilder.Redirect.appendTo(site.resolve('cluster.log').toFile()))
            def process = builder.start()
            process.waitFor()
            return process.exitValue()
        }

        expect:
        launch('cpu') == 0
        launch('gpu') == 1
        def exits = cluster.newLaunchExits()
        exits*.zone == ['cpu', 'gpu']
        exits*.status == [0, 1]
        exits.every { it.seconds < 5 }
        cluster.newLaunchExits().isEmpty()
    }

    def 'a site that already holds a database is refused'() {
        given:
        Path site = Files.createTempDirectory('nfhs')
        Files.createFile(site.resolve('task.db'))

        when:
        new ManagedCluster(site, Paths.get('/bin/hs'), new HyperShellConfig([:])).prepare()

        then:
        def error = thrown(nextflow.exception.AbortOperationException)
        error.message.contains('earlier run')
    }

    def 'an idle timeout of zero keeps clients for the run'() {
        expect:
        !new ManagedCluster(Paths.get('/s'), Paths.get('/bin/hs'), new HyperShellConfig(launcher: 'srun', clientIdleTimeout: '0s'))
                .command(1).contains('--timeout')
    }

    def 'shell quoting survives quotes'() {
        expect:
        ManagedCluster.shellQuote("it's") == "'it'\\''s'"
    }
}
