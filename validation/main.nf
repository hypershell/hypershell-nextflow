// SPDX-FileCopyrightText: 2026 Geoffrey Lentner
// SPDX-License-Identifier: Apache-2.0

// The plugin's smoke test: many small tasks, a value checked end to end, a retry that succeeds,
// and a failure that is ignored. CI runs it after `make install`; it needs `hs` on the PATH.

process SQUARE {
    cpus 1
    memory '64 MB'
    time '1m'

    input:
    val x

    output:
    tuple val(x), stdout

    script:
    """
    echo \$(( ${x} * ${x} ))
    """
}

process FLAKY {
    errorStrategy 'retry'
    maxRetries 1

    input:
    val x

    output:
    stdout

    script:
    """
    if [ ${task.attempt} -lt 2 ]; then echo 'failing on purpose' >&2; exit 75; fi
    echo recovered-${x}
    """
}

process BROKEN {
    errorStrategy 'ignore'

    script:
    """
    exit 3
    """
}

workflow {
    SQUARE(channel.of(1..20))
        .map { x, y -> y.trim() as int }
        .sum()
        .view { total -> "sum of squares: ${total}" }
    FLAKY(channel.of('a')).view { text -> text.trim() }
    BROKEN()
}
