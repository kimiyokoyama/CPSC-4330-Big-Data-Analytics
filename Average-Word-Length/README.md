# Average Word Length

A Java Hadoop MapReduce program that calculates average word length, grouped by the first letter or digit of each word. I built this for CPSC 4330 at Seattle University.

## How it works

The mapper splits each input line on whitespace. For each token, it finds the first letter or digit and counts all letters and digits in the token. Punctuation does not contribute to the length, and tokens with no letters or digits are skipped.

The reducer sums the lengths in each group and divides by the number of tokens.

Grouping is case-sensitive, so `A` and `a` are separate keys. Digits can also be group keys.

For example, this input:

```text
Apple ant! banana
```

produces these averages:

```text
A    5.0
a    3.0
b    6.0
```

## Files

- `src/LetterMapper.java` — processes tokens and assigns groups
- `src/AverageReducer.java` — calculates each group's average
- `src/AvgWordLength.java` — configures and runs the Hadoop job
- `output/part-r-00000` — saved sample output
- `build/avgwordlength.jar` — prebuilt coursework JAR
- `docs/CPSC4330_Assignment2.pdf` — assignment description

## Build and run

Requires a compatible JDK and Hadoop installation, with `hadoop` available on your PATH.

From this project directory:

```sh
mkdir -p build/classes
javac -cp "$(hadoop classpath)" -d build/classes src/*.java
jar cf build/avgwordlength.jar -C build/classes .
hadoop jar build/avgwordlength.jar stubs.AvgWordLength /path/to/input /path/to/output
```

The paths use Hadoop's configured filesystem. The output directory must not already exist. Input files should contain plain text.

These build commands have not been verified in a fresh Hadoop environment.

## What I practiced

Defining mapper and reducer types, configuring a Hadoop job, and calculating grouped averages from individual observations.

## Current limitations

Words are defined by whitespace. For example, `well-known` is counted as one word with nine letters.

The program preserves capitalization and does not split punctuation-separated words. These choices affect how the averages should be interpreted.
