# Gold Layer

The Gold layer contains two independent implementations:

## Star Schema Architecture

![Global Retail Star Schema Diagram](Global%20Retail%20Star%20Schema%20Diagram.png)

## Directories

### 1. BatchDBT

Contains the batch ELT implementation using dbt, including dimensional modeling, SCD Type 2, macros, tests, and pipeline orchestration.

**Instructions:** Read `BatchDBT/README.md` before exploring this directory.

### 2. StreamEventHouse

Contains the real-time streaming implementation using Microsoft Fabric Eventhouse, KQL, and Activator.

**Instructions:** Read `StreamEventHouse/README.md` before exploring this directory.

## Important

- Each directory has its own README containing implementation details and instructions.
- Follow the instructions provided in the respective README.
- Refer to the documentation before modifying or executing any files.
- Do not mix batch and streaming implementations.
