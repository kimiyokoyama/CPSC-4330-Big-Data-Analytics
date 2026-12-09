# Big Data Analytics

Selected projects from CPSC 4330 at Seattle University. I used Java and Hadoop to explore how text-processing tasks can be broken into MapReduce jobs.

## Projects

### [Library Search Engine](Library-Search-Engine/)

Builds an inverted index from book records using two MapReduce jobs. The first removes duplicate keyword–book references. The second collects the references for each keyword and outputs the three keywords associated with the most books in each reducer.

This project helped me work through composite keys, custom sorting, partitioning, and passing data between jobs.

### [Average Word Length](Average-Word-Length/)

Groups words by their first letter or digit and calculates the average word length for each group. Includes the Java mapper, reducer, job driver, and sample output.

## Running the projects

Each project has its own README explaining the input format, implementation, and current limitations.

Running the programs requires a Java environment compatible with your Hadoop installation and a configured Hadoop runtime.

These projects were developed as coursework. The build commands are provided as a starting point and may need adjustments for your environment.
