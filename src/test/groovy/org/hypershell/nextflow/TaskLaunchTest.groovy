// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.TimeUnit

import nextflow.util.Duration
import spock.lang.Specification
import spock.lang.Timeout

class TaskLaunchTest extends Specification {

    def 'the command runs the wrapper in place of the shell, logging to .command.log'() {
        expect:
        TaskLaunch.command(Paths.get('/work/ab/cdef')) == "{ cd '/work/ab/cdef' && exec bash .command.run; } > '/work/ab/cdef/.command.log' 2>&1"
    }

    def 'paths are single-quoted: spaces, dollars, globs and quotes are left alone'() {
        expect:
        TaskLaunch.quote("/w/it's \$HOME *") == "'/w/it'\\''s \$HOME *'"
        TaskLaunch.command(Paths.get('/my work/ab')).startsWith("{ cd '/my work/ab' && ")
    }

    def 'the command runs a wrapper in a directory whose name would expand'() {
        given:
        Path root = Files.createTempDirectory('nfhs')
        Path dir = Files.createDirectories(root.resolve('c\$HOME d*'))
        dir.resolve('.command.run').text = 'echo ran in "$PWD"\n'

        when:
        def process = new ProcessBuilder('/bin/sh', '-c', TaskLaunch.command(dir)).start()
        process.waitFor()

        then:
        process.exitValue() == 0
        dir.resolve('.command.log').text.trim() == "ran in ${dir}".toString()
    }

    def 'a command that cannot start says why in .command.log'() {
        given:
        Path dir = Files.createTempDirectory('nfhs')

        when: 'there is no wrapper to run'
        def process = new ProcessBuilder('/bin/sh', '-c', TaskLaunch.command(dir)).start()
        process.waitFor()

        then:
        process.exitValue() != 0
        dir.resolve('.command.log').text.contains('.command.run')
    }

    def 'the header sets the directory and, by default, the kill watcher'() {
        when:
        def header = TaskLaunch.header(Paths.get('/work/ab'), Duration.of('10s'))

        then:
        header.startsWith("NXF_CHDIR='/work/ab'\n")
        header.contains("[ -e '/work/ab/.command.kill' ]")
        header.contains('kill -TERM $$')
        header.contains('sleep 10;')
        header.contains('</dev/null >/dev/null 2>&1 3>&- 4>&- 5>&- 6>&- 7>&- 8>&- 9>&- &')
        header.contains('if [ "${1:-nxf_main}" = nxf_main ]; then')
    }

    def 'a zero kill poll leaves the watcher out'() {
        expect:
        TaskLaunch.header(Paths.get('/work/ab'), Duration.of('0s')) == "NXF_CHDIR='/work/ab'\n"
        TaskLaunch.header(Paths.get('/work/ab'), null) == "NXF_CHDIR='/work/ab'\n"
    }

    def 'a fractional kill poll rounds up to whole seconds'() {
        expect:
        TaskLaunch.header(Paths.get('/w'), Duration.of('1500ms')).contains('sleep 2;')
    }

    @Timeout(30)
    def 'the watcher stops a running wrapper when the kill file appears'() {
        given: 'a wrapper shaped like Nextflow\'s: the header, then a TERM trap that records it'
        Path dir = Files.createTempDirectory('nfhs')
        def script = dir.resolve('.command.run')
        script.text = '#!/bin/bash\n' + TaskLaunch.header(dir, Duration.of('1s')) +
                "trap 'echo terminated > ${dir}/trapped; exit 143' TERM\n" +
                'sleep 60 & wait $!\n'
        def process = new ProcessBuilder('bash', script.toString()).directory(dir.toFile()).start()

        when:
        sleep 1500
        Files.createFile(dir.resolve(TaskLaunch.KILL_FILE))
        def ended = process.waitFor(10, TimeUnit.SECONDS)

        then:
        ended
        process.exitValue() == 143
        dir.resolve('trapped').text.trim() == 'terminated'

        cleanup:
        process?.destroyForcibly()
    }

    @Timeout(30)
    def 'the watcher ends with the wrapper and holds nothing open'() {
        given:
        Path dir = Files.createTempDirectory('nfhs')
        def script = dir.resolve('.command.run')
        script.text = '#!/bin/bash\n' + TaskLaunch.header(dir, Duration.of('1s')) + 'echo done\n'

        when: 'the wrapper finishes at once; reading its output to the end must not wait on the watcher'
        def started = System.currentTimeMillis()
        def process = new ProcessBuilder('bash', script.toString()).directory(dir.toFile()).start()
        def output = process.inputStream.text
        process.waitFor()

        then:
        output.trim() == 'done'
        System.currentTimeMillis() - started < 900
    }

    @Timeout(30)
    def 'a traced wrapper is not held open by the watcher'() {
        given: 'a wrapper shaped like Nextflow\'s with tracing on: it runs itself again as nxf_trace inside a tee pipeline'
        Path dir = Files.createTempDirectory('nfhs')
        def script = dir.resolve('.command.run')
        script.text = '#!/bin/bash\n' + TaskLaunch.header(dir, Duration.of('10s')) +
                'NXF_ENTRY=${1:-nxf_main}\n' +
                'if [ "$NXF_ENTRY" = nxf_trace ]; then echo traced; exit 0; fi\n' +
                '(set -o pipefail; (bash "$0" nxf_trace | tee out) 3>&1 1>&2 2>&3 | tee err) 3>&1 1>&2 2>&3 &\n' +
                'wait $!\n'

        when:
        def started = System.currentTimeMillis()
        def process = new ProcessBuilder('bash', script.toString()).directory(dir.toFile()).start()
        process.waitFor()
        def elapsed = System.currentTimeMillis() - started

        then: 'it ends at once, not after the 10 s poll'
        process.exitValue() == 0
        dir.resolve('out').text.trim() == 'traced'
        elapsed < 3000
    }

    def 'tag values are one bounded line'() {
        expect:
        TaskLaunch.tagValue(null) == null
        TaskLaunch.tagValue('ALIGN (sample 1)') == 'ALIGN (sample 1)'
        TaskLaunch.tagValue('a\nb\tc') == 'a b c'
        TaskLaunch.tagValue('x' * 300).length() == TaskLaunch.TAG_VALUE_LIMIT
    }

    def 'timeouts are whole seconds, rounded up'() {
        expect:
        TaskLaunch.seconds(null) == null
        TaskLaunch.seconds(Duration.of('0s')) == null
        TaskLaunch.seconds(Duration.of('1h')) == 3600L
        TaskLaunch.seconds(Duration.of('1500ms')) == 2L
    }
}
