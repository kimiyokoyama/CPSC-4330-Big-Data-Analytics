# Library Search Engine

A Java Hadoop project that builds keyword-to-book references from book records. I built it for CPSC 4330 to explore inverted indexes, composite keys, and workflows with multiple MapReduce jobs.

## Input

Each line contains a publication year, title, and text, separated by tabs:

```text
2020<TAB>Example Book<TAB>biology cells evolution
2023<TAB>Another Book<TAB>cells genetics
```

Replace `<TAB>` with actual tab characters.

The mapper lowercases the text and splits it using Java's `\W+` regular expression. Lines with missing fields or an invalid year are skipped.

## How it works

### Job 1: Create unique book references

The mapper emits composite keys containing a keyword, negative publication year, and title.

The custom key sorts records by keyword, year descending, and title. A custom partitioner keeps records for the same keyword together, while the combiner and reducer remove duplicate keyword–book references.

### Job 2: Collect and rank keywords

The second job groups the intermediate records by keyword and builds a list of book references.

Each reducer keeps the three keywords associated with the most books and writes those lists during cleanup.

Final records have this format:

```text
keyword    [year:title, year:title, ...]
```

## Files

- `LibrarySearchEngine.java` — both MapReduce jobs, custom key, and partitioner
- `LibrarySearchEngine.pdf` — accompanying design document

## Build and run

Requires a compatible JDK and Hadoop installation, with `hadoop` available on your PATH.

From this project directory:

```sh
mkdir -p build/classes
javac -cp "$(hadoop classpath)" -d build/classes LibrarySearchEngine.java
jar cf build/library-search-engine.jar -C build/classes .
hadoop jar build/library-search-engine.jar edu.seattleu.LibrarySearchEngine /path/to/input /path/to/intermediate /path/to/output
```

The paths use Hadoop's configured filesystem. The intermediate and final output directories must not already exist.

These build commands have not been verified in a fresh Hadoop environment.

## Current limitations

- Keyword selection happens independently in each reducer. With multiple reducers, the output can contain more than three keywords overall.
- The second job shuffles the data again without explicitly sorting its values, so final book lists are not guaranteed to remain in publication-year order.
- Ties in reference counts have no explicit tie-breaking rule.
- The program generates index output files. An interactive keyword-query interface is a possible extension.
- Books are identified by year and title, so distinct books sharing both are treated as the same reference for a keyword.

## What I practiced

Implementing `WritableComparable`, controlling partitioning, deduplicating composite keys, and passing intermediate results between MapReduce jobs.

Next improvements would include explicitly sorting the final book lists and making keyword selection configurable.
