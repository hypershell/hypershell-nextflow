// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions

import nextflow.exception.AbortOperationException
import spock.lang.Specification

class CommandsTest extends Specification {

    Path dir = Files.createTempDirectory('nfhs')

    private Path script(String name, String text) {
        def path = dir.resolve(name)
        path.text = text
        Files.setPosixFilePermissions(path, PosixFilePermissions.fromString('rwxr-xr-x'))
        return path
    }

    def 'finds the command on the PATH'() {
        given:
        def hs = script('hs', '#!/usr/bin/python3\n')

        expect:
        Commands.resolve('hs', "/nonexistent:${dir}") == hs
    }

    def 'takes a path as given'() {
        given:
        def hs = script('hs', '#!/usr/bin/python3\n')

        expect:
        Commands.resolve(hs.toString()) == hs
    }

    def 'says how to install HyperShell when it is missing'() {
        when:
        Commands.resolve('hs', dir.toString())

        then:
        def error = thrown(AbortOperationException)
        error.message.contains('uv tool install')
    }

    def 'refuses a path that is not executable'() {
        given:
        def path = dir.resolve('hs')
        path.text = 'x'

        when:
        Commands.resolve(path.toString())

        then:
        thrown(AbortOperationException)
    }

    def 'reads a direct shebang'() {
        expect:
        Commands.interpreterOf(script('hs', '#!/opt/venv/bin/python3.12\nimport sys\n')) == ['/opt/venv/bin/python3.12']
    }

    def 'reads an env shebang as words'() {
        expect:
        Commands.interpreterOf(script('hs', '#!/usr/bin/env python3\n')) == ['/usr/bin/env', 'python3']
    }

    def 'reads the trampoline pip writes for long interpreter paths'() {
        given:
        def text = '#!/bin/sh\n\'\'\'exec\' "/very/long/path/to/venv/bin/python" "$0" "$@"\n\' \'\'\'\n'

        expect:
        Commands.interpreterOf(script('hs', text)) == ['/very/long/path/to/venv/bin/python']
    }

    def 'refuses a plain shell script'() {
        when:
        Commands.interpreterOf(script('hs', '#!/bin/sh\nexec something "$@"\n'))

        then:
        def error = thrown(AbortOperationException)
        error.message.contains('hypershell.python')
    }

    def 'refuses a binary'() {
        when:
        Commands.interpreterOf(script('hs', 'ELF....'))

        then:
        thrown(AbortOperationException)
    }
}
