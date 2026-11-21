// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

package org.hypershell.nextflow

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths

import groovy.transform.CompileStatic
import nextflow.exception.AbortOperationException

/**
 * Finding `hs` and the Python that runs it.
 *
 * The bridge must run under the interpreter HyperShell is installed in. Every way of installing
 * the `hs` command (pip, `uv tool`, pipx, Homebrew) writes a console script whose first line
 * names that interpreter, either directly (`#!/path/to/python`) or, for long paths, through a
 * `/bin/sh` trampoline on its second line (`'''exec' "/path/to/python" "$0" "$@"`).
 */
@CompileStatic
class Commands {

    /** The executable `command` resolves to: a path as given, else the first match on `PATH`. */
    static Path resolve(String command, String searchPath = System.getenv('PATH')) {
        if( command.contains('/') ) {
            final path = Paths.get(command).toAbsolutePath()
            if( !Files.isExecutable(path) )
                throw new AbortOperationException("hypershell.command '${command}' is not an executable file")
            return path
        }
        for( String dir : (searchPath ?: '').split(File.pathSeparator) ) {
            if( !dir )
                continue
            final candidate = Paths.get(dir, command)
            if( Files.isRegularFile(candidate) && Files.isExecutable(candidate) )
                return candidate
        }
        throw new AbortOperationException("Cannot find the HyperShell command '${command}' on the PATH. Install " +
                "HyperShell 2.9.0a8 or later (e.g. `uv tool install --prerelease allow 'hypershell>=2.9.0a8'`) or set " +
                "hypershell.command to its full path")
    }

    /** The interpreter words that run `hs`, read from its first lines. */
    static List<String> interpreterOf(Path script) {
        final List<String> lines = []
        try {
            Files.newBufferedReader(script, StandardCharsets.UTF_8).withCloseable { reader ->
                for( int i = 0; i < 2; i++ ) {
                    final line = reader.readLine()
                    if( line == null )
                        break
                    lines << line
                }
            }
        }
        catch( IOException | java.nio.charset.MalformedInputException e ) {
            throw cannotFind(script, "it cannot be read as a script (${e.message})")
        }
        if( !lines || !lines[0].startsWith('#!') )
            throw cannotFind(script, 'it is not a script')
        final shebang = lines[0].substring(2).trim()
        if( shebang ==~ /\/bin\/(ba)?sh/ && lines.size() > 1 ) {
            final trampoline = lines[1] =~ /^'''exec' "?([^"\s]+)"? /
            if( trampoline.find() )
                return [trampoline.group(1)]
        }
        if( !shebang || shebang ==~ /\/bin\/(ba)?sh.*/ )
            throw cannotFind(script, "its first line ('${lines[0]}') does not name a Python interpreter")
        return shebang.split(/\s+/).toList()
    }

    private static AbortOperationException cannotFind(Path script, String reason) {
        return new AbortOperationException("Cannot tell which Python runs HyperShell from ${script}: ${reason}. " +
                'Set hypershell.python to the interpreter HyperShell is installed in')
    }
}
