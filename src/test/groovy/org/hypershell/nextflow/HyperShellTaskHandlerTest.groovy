// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Files
import java.nio.file.Path

import nextflow.exception.ProcessException
import nextflow.Session
import nextflow.processor.TaskConfig
import nextflow.processor.TaskId
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import nextflow.util.Duration
import spock.lang.Specification

class HyperShellTaskHandlerTest extends Specification {

    Path dir = Files.createTempDirectory('nfhs')
    HyperShellService service = Mock(HyperShellService)
    HyperShellExecutor executor = Mock(HyperShellExecutor) {
        getService() >> service
        getHyperShellConfig() >> new HyperShellConfig([:])
        getExitReadTimeout() >> Duration.of('300ms')
    }

    private HyperShellTaskHandler handler() {
        def processor = Mock(TaskProcessor) { getName() >> 'ALIGN'; getSession() >> Mock(Session); getProcessEnvironment() >> [:] }
        def task = new TaskRun(id: TaskId.of(1), name: 'ALIGN (1)', workDir: dir, config: new TaskConfig(cpus: 2),
                processor: processor)
        return new HyperShellTaskHandler(task, executor)
    }

    private HyperShellTaskHandler submitted(String id = 'id-1') {
        def handler = handler()
        handler.onSubmitted(id)
        return handler
    }

    private HyperShellTaskHandler running(String id = 'id-1') {
        def handler = submitted(id)
        handler.status = TaskStatus.RUNNING
        return handler
    }

    def 'submit builds the request and queues the task, which stays NEW until HyperShell has it'() {
        given:
        def handler = handler()

        when:
        handler.submit()

        then:
        1 * service.enqueue(handler)
        handler.status == TaskStatus.NEW
        handler.request().args == TaskLaunch.command(dir)
        handler.request().cores == 2

        when:
        handler.onSubmitted('abc')

        then:
        handler.status == TaskStatus.SUBMITTED
        handler.hyperShellId == 'abc'
    }

    def 'a failed submission completes the task with the reason'() {
        given:
        def handler = handler()

        when:
        handler.onSubmitFailed(new RuntimeException('database is locked'))

        then:
        handler.checkIfCompleted()
        handler.task.error instanceof ProcessException
        handler.task.error.message == 'database is locked'
    }

    def 'not running until a client has the task and the wrapper has begun'() {
        given:
        def handler = submitted()
        service.isMissing(_) >> false
        service.row('id-1') >>> [null, [client_id: null, completed: false], [client_id: 'c1', completed: false],
                                 [client_id: 'c1', completed: false]]
        service.isAvailable() >> true

        expect:
        !handler.checkIfRunning()
        !handler.checkIfRunning()
        !handler.checkIfRunning()   // a client has it, the wrapper has not started

        when:
        Files.createFile(dir.resolve('.command.begin'))

        then:
        handler.checkIfRunning()
        handler.status == TaskStatus.RUNNING
    }

    def 'a completed row counts as started even without .command.begin'() {
        given:
        service.isAvailable() >> true
        def handler = submitted()
        service.row('id-1') >> [completed: true, exit_status: 0]

        expect:
        handler.checkIfRunning()
    }

    def 'completes with the value in .exitcode'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: 3, client_host: 'node7']
        dir.resolve('.exitcode').text = '3'
        dir.resolve('.command.out').text = 'aligned'

        expect:
        handler.checkIfCompleted()
        handler.task.exitStatus == 3
        handler.task.error == null
        handler.task.stdout == 'aligned'   // TaskRun reads the file it was given

    }

    def 'not completed while the row is unfinished, even if .exitcode exists'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: false, client_id: 'c'] 
        service.isAvailable() >> true
        dir.resolve('.exitcode').text = '0'

        expect:
        !handler.checkIfCompleted()
    }

    def 'waits for .exitcode to appear, then fails naming it'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: 0]

        expect:
        !handler.checkIfCompleted()

        when:
        sleep 400

        then:
        handler.checkIfCompleted()
        handler.task.exitStatus == Integer.MAX_VALUE
        handler.task.error.message.contains('.exitcode')
    }

    def 'a signal death without .exitcode becomes 128 + N'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: -9]

        when:
        handler.checkIfCompleted()
        sleep 400
        def done = handler.checkIfCompleted()

        then:
        done
        handler.task.exitStatus == 137
        handler.task.error == null
    }

    def 'a resource error fails at once with what was asked'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: -1002]

        expect:
        handler.checkIfCompleted()
        handler.task.error.message.contains('2 cores')
        handler.task.exitStatus == Integer.MAX_VALUE
    }

    def 'a cancel we asked for ends the task as aborted'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: -1]

        when:
        handler.kill()
        def done = handler.checkIfCompleted()

        then:
        done
        handler.task.aborted
        handler.task.exitStatus == Integer.MAX_VALUE
    }

    def 'a cancel from outside Nextflow is an error, after the grace'() {
        given:
        service.isAvailable() >> true
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: -1]

        when:
        handler.checkIfCompleted()
        sleep 400
        def done = handler.checkIfCompleted()

        then:
        done
        handler.task.error.message.contains('outside Nextflow')
    }

    def 'a vanished row fails after the grace unless .exitcode tells the end'() {
        given:
        def handler = running()
        service.row('id-1') >> null
        service.isMissing('id-1') >> true
        service.isAvailable() >> true

        expect:
        !handler.checkIfCompleted()

        when:
        sleep 400

        then:
        handler.checkIfCompleted()
        handler.task.error.message.contains('disappeared')
    }

    def 'with the bridge down, .exitcode alone completes the task'() {
        given:
        def handler = running()
        service.row('id-1') >> null
        service.isMissing('id-1') >> false
        service.isAvailable() >> false
        dir.resolve('.exitcode').text = '0\n'

        expect:
        handler.checkIfCompleted()
        handler.task.exitStatus == 0
    }

    def 'with the bridge down, a stale cached row does not hide .exitcode'() {
        given:
        def handler = running()
        service.row('id-1') >> [completed: false, client_id: 'c']   // the last row before the outage
        service.isAvailable() >> false
        dir.resolve('.exitcode').text = '4'

        expect:
        handler.checkIfCompleted()
        handler.task.exitStatus == 4
    }

    def 'with the bridge down, the work directory says when a task started'() {
        given:
        def handler = submitted()
        service.row('id-1') >> [completed: false, client_id: null]
        service.isAvailable() >> false
        Files.createFile(dir.resolve('.command.begin'))

        expect:
        handler.checkIfRunning()
    }

    def 'a row that vanishes before the task starts is still settled'() {
        given:
        def handler = submitted()
        service.row('id-1') >> null
        service.isMissing('id-1') >> true
        service.isAvailable() >> true

        expect: 'it moves on to the completion check, which fails it after the grace'
        handler.checkIfRunning()
        !handler.checkIfCompleted()

        when:
        sleep 400

        then:
        handler.checkIfCompleted()
        handler.task.error.message.contains('disappeared')
    }

    def 'a command that failed before the wrapper began fails fast with its log'() {
        given:
        def handler = running()
        service.row('id-1') >> [completed: true, exit_status: 127, client_host: 'node3']
        service.isAvailable() >> true
        dir.resolve('.command.log').text = 'sh: bash: command not found\n'

        when:
        handler.checkIfCompleted()
        sleep 400
        def done = handler.checkIfCompleted()

        then:
        done
        handler.task.error.message.contains('before Nextflow\'s wrapper began on node3')
        handler.task.error.message.contains('bash: command not found')
        handler.task.exitStatus == 127   // kept for errorStrategy
    }

    def 'a status check never throws'() {
        given:
        def handler = running()
        service.row(_) >> { throw new IllegalStateException('boom') }

        expect:
        !handler.checkIfCompleted()
        !submitted('id-2').checkIfRunning()
    }

    def 'kill before submission takes the task back'() {
        given:
        def handler = handler()

        when:
        handler.kill()

        then:
        1 * service.withdraw(handler)
        0 * service.cancel(_)
        handler.killRequested
    }

    def 'kill after submission cancels the row and writes the kill file'() {
        given:
        def handler = submitted()

        when:
        handler.kill()

        then:
        1 * service.cancel('id-1')
        Files.exists(dir.resolve('.command.kill'))
    }

    def 'a kill that raced the submission is applied once HyperShell has the task'() {
        given:
        def handler = handler()
        handler.kill()

        when:
        handler.onSubmitted('late')

        then:
        1 * service.cancel('late')
    }

    def 'an empty or partial .exitcode is not an exit status'() {
        given:
        def handler = handler()

        expect:
        handler.readExitFile() == null

        when:
        dir.resolve('.exitcode').text = ''

        then:
        handler.readExitFile() == null

        when:
        dir.resolve('.exitcode').text = 'x'

        then:
        handler.readExitFile() == null
    }
}
