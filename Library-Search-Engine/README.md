# Library Search Engine

## Overview
A simple library search engine which, given a key, returns a list of documents containing this key word,
ordered by the year of publication.

## Concepts Practiced
- Mapper, combiner, partitioner-sort-shuffle-reducer pipelines
- Implemented customerized values (writablecomparable)
- Type consistency between input and output

## Files
- `LibrarySearchEngine.java` – Implements the full Hadoop MapReduce pipeline (mapper, combiner, partitioner/sort/shuffle, reducer) to build an inverted index from book data
- `LibrarySearchEngine.pdf` – sketch for the search engine design, time complexity, and data structure

## How It Works
The program builds an inverted index from a collection of books using Hadoop MapReduce.

The mapper processes each book, tokenizes the text into keywords, and emits (keyword, book info) pairs. A combiner reduces duplicate entries locally to improve efficiency. During the shuffle and sort phase, records are grouped by keyword and ordered using a custom WritableComparable to ensure books are sorted by year in descending order.

The reducer aggregates all books for each keyword and outputs a list of documents containing that keyword, ordered by publication year.

## Key Takeaways
- Learned how the full MapReduce pipeline works end-to-end (mapper → combiner → shuffle/sort → reducer)
- Understood how to design an inverted index for keyword-based search
- Gained experience using WritableComparable to control sorting and data flow
- Saw how data representation impacts efficiency and scalability in distributed systems
