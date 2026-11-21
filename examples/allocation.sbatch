#!/bin/bash
#SBATCH --job-name=pipeline
#SBATCH --account=myacct
#SBATCH --partition=cpu
#SBATCH --nodes=4
#SBATCH --exclusive
#SBATCH --time=08:00:00
# One allocation for the whole pipeline: Nextflow runs on the first node, and HyperShell starts a
# client on every node (the first one included) as a job step.

module load nextflow
nextflow run nf-core/rnaseq -profile singularity -c allocation.config --input samples.csv --outdir results
