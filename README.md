# Java Stream API

## A Senior-Engineer Interview Masterclass

*From beginner fundamentals to JVM internals, Spliterators, parallel execution, and production-grade patterns. Java 17+.*

---

### How to use this document

Read top-to-bottom on the first pass. Re-read sections in isolation before interviews. Every method section follows the same anatomy: Syntax → Internal working → Time/Memory → Real-world example → Performance → Common mistakes → Interview traps → Follow-ups. Skip nothing on the first pass; the interview traps in every method are exactly where 80 percent of candidates lose points.

---

## Table of Contents

- [1. Introduction: What Streams Actually Are](#1-introduction-what-streams-actually-are)
  - [1.1 Why Java introduced Streams (Java 8, 2014)](#11-why-java-introduced-streams-java-8-2014)
  - [1.2 Collection vs Stream — the distinction that anchors every other answer](#12-collection-vs-stream-the-distinction-that-anchors-every-other-answer)
  - [1.3 Internal iteration vs external iteration](#13-internal-iteration-vs-external-iteration)
  - [1.4 Declarative vs imperative](#14-declarative-vs-imperative)
  - [1.5 Lazy evaluation — the source of most performance wins and most bugs](#15-lazy-evaluation-the-source-of-most-performance-wins-and-most-bugs)
  - [1.6 Functional programming concepts that streams depend on](#16-functional-programming-concepts-that-streams-depend-on)
- [2. Stream Lifecycle, Architecture, and Pipeline Internals](#2-stream-lifecycle-architecture-and-pipeline-internals)
  - [2.1 The three-phase model](#21-the-three-phase-model)
  - [2.2 The Sink chaining model](#22-the-sink-chaining-model)
  - [2.3 Stateless vs stateful operations](#23-stateless-vs-stateful-operations)
  - [2.4 Short-circuiting operations](#24-short-circuiting-operations)
  - [2.5 StreamOpFlag — the JVM's internal characteristic system](#25-streamopflag-the-jvms-internal-characteristic-system)
  - [2.6 How a terminal operation actually executes](#26-how-a-terminal-operation-actually-executes)
- [3. Stream Creation — Every Approach, With Tradeoffs](#3-stream-creation-every-approach-with-tradeoffs)
  - [3.1 Collection.stream() — the default workhorse](#31-collectionstream-the-default-workhorse)
  - [3.2 Arrays.stream() — the primitive-friendly source](#32-arraysstream-the-primitive-friendly-source)
  - [3.3 Stream.of() — quick literal streams](#33-streamof-quick-literal-streams)
  - [3.4 Stream.generate() — infinite supplier-driven streams](#34-streamgenerate-infinite-supplier-driven-streams)
  - [3.5 Stream.iterate() — sequence generators](#35-streamiterate-sequence-generators)
  - [3.6 Primitive streams — IntStream, LongStream, DoubleStream](#36-primitive-streams-intstream-longstream-doublestream)
  - [3.7 BufferedReader.lines() — line-oriented I/O](#37-bufferedreaderlines-line-oriented-io)
  - [3.8 Files.lines() — preferred file-streaming API](#38-fileslines-preferred-file-streaming-api)
  - [3.9 Other creation APIs worth knowing](#39-other-creation-apis-worth-knowing)
- [4. Intermediate Operations — Method-by-Method Deep Dive](#4-intermediate-operations-method-by-method-deep-dive)
  - [4.1 filter(Predicate<T>)](#41-filterpredicatet)
    - [Syntax](#syntax)
    - [Internal working](#internal-working)
    - [Time / memory](#time-memory)
    - [Real-world enterprise example](#real-world-enterprise-example)
    - [Performance considerations](#performance-considerations)
    - [Common mistakes](#common-mistakes)
    - [Interview traps](#interview-traps)
    - [Follow-up questions an interviewer will ask](#follow-up-questions-an-interviewer-will-ask)
  - [4.2 map(Function<T,R>)](#42-mapfunctiontr)
    - [Syntax](#syntax)
    - [Internal working](#internal-working)
    - [Time / memory](#time-memory)
    - [Real-world example](#real-world-example)
    - [Performance considerations](#performance-considerations)
    - [Common mistakes](#common-mistakes)
    - [Interview traps](#interview-traps)
  - [4.3 flatMap(Function<T, Stream<R>>)](#43-flatmapfunctiont-streamr)
    - [Syntax](#syntax)
    - [Internal working](#internal-working)
    - [Real-world example](#real-world-example)
    - [Common mistakes](#common-mistakes)
    - [Interview traps](#interview-traps)
  - [4.4 distinct()](#44-distinct)
    - [Internal working](#internal-working)
    - [Time / memory](#time-memory)
    - [Real-world & traps](#real-world-traps)
  - [4.5 sorted() and sorted(Comparator)](#45-sorted-and-sortedcomparator)
    - [Internal working](#internal-working)
    - [Performance](#performance)
  - [4.6 peek(Consumer<T>)](#46-peekconsumert)
  - [4.7 limit(n) and skip(n)](#47-limitn-and-skipn)
  - [4.8 takeWhile(Predicate) and dropWhile(Predicate) — Java 9+](#48-takewhilepredicate-and-dropwhilepredicate-java-9)
- [5. Terminal Operations — Method-by-Method](#5-terminal-operations-method-by-method)
  - [5.1 collect(Collector) — the universal accumulator](#51-collectcollector-the-universal-accumulator)
    - [Syntax](#syntax)
    - [Internal working](#internal-working)
    - [The Collectors utility class — the methods that matter](#the-collectors-utility-class-the-methods-that-matter)
  - [5.2 toMap and duplicate key handling — the #1 collect interview topic](#52-tomap-and-duplicate-key-handling-the-1-collect-interview-topic)
  - [5.3 groupingBy — the multi-tool](#53-groupingby-the-multi-tool)
  - [5.4 partitioningBy — the boolean special case](#54-partitioningby-the-boolean-special-case)
  - [5.5 mapping, filtering, collectingAndThen — the adapter collectors](#55-mapping-filtering-collectingandthen-the-adapter-collectors)
  - [5.6 summarizingInt/Long/Double — one-pass statistics](#56-summarizingintlongdouble-one-pass-statistics)
  - [5.7 reduce() — the general-purpose fold](#57-reduce-the-general-purpose-fold)
    - [Three overloads](#three-overloads)
    - [Internal working](#internal-working)
    - [Critical correctness rules](#critical-correctness-rules)
  - [5.8 forEach and forEachOrdered](#58-foreach-and-foreachordered)
  - [5.9 count, min, max, findFirst, findAny, anyMatch, allMatch, noneMatch, toArray](#59-count-min-max-findfirst-findany-anymatch-allmatch-nonematch-toarray)
    - [count()](#count)
    - [min(Comparator) / max(Comparator)](#mincomparator-maxcomparator)
    - [findFirst() / findAny()](#findfirst-findany)
    - [anyMatch / allMatch / noneMatch](#anymatch-allmatch-nonematch)
    - [toArray() / toArray(IntFunction generator)](#toarray-toarrayintfunction-generator)
- [6. Parallel Streams — Done Right](#6-parallel-streams-done-right)
  - [6.1 The execution model — ForkJoinPool.commonPool](#61-the-execution-model-forkjoinpoolcommonpool)
  - [6.2 Work stealing](#62-work-stealing)
  - [6.3 Spliterator — the data-splitting interface](#63-spliterator-the-data-splitting-interface)
    - [Characteristics — the eight flags](#characteristics-the-eight-flags)
    - [Why SUBSIZED matters so much](#why-subsized-matters-so-much)
  - [6.4 The data-flow for parallel execution](#64-the-data-flow-for-parallel-execution)
  - [6.5 When parallel streams improve performance](#65-when-parallel-streams-improve-performance)
  - [6.6 When parallel streams DEGRADE performance](#66-when-parallel-streams-degrade-performance)
  - [6.7 Stateful lambda dangers — the silent corrupter](#67-stateful-lambda-dangers-the-silent-corrupter)
  - [6.8 Benchmarking — measure, don't guess](#68-benchmarking-measure-dont-guess)
- [7. Functional Interfaces — The Type System Behind Streams](#7-functional-interfaces-the-type-system-behind-streams)
  - [7.1 The core six](#71-the-core-six)
  - [7.2 Primitive specializations — avoid boxing](#72-primitive-specializations-avoid-boxing)
- [8. Lambda Internals — invokedynamic and LambdaMetafactory](#8-lambda-internals-invokedynamic-and-lambdametafactory)
  - [8.1 What the compiler emits](#81-what-the-compiler-emits)
  - [8.2 Capturing vs non-capturing lambdas](#82-capturing-vs-non-capturing-lambdas)
  - [8.3 Effectively final](#83-effectively-final)
  - [8.4 Method references — five flavors](#84-method-references-five-flavors)
- [9. Optional with Streams](#9-optional-with-streams)
  - [9.1 Stream-producing terminals](#91-stream-producing-terminals)
  - [9.2 Optional.stream() — Java 9+](#92-optionalstream-java-9)
  - [9.3 Optional anti-patterns](#93-optional-anti-patterns)
- [10. Performance Optimization — Where the Money Is](#10-performance-optimization-where-the-money-is)
  - [10.1 Boxing and unboxing — the silent tax](#101-boxing-and-unboxing-the-silent-tax)
  - [10.2 Stream fusion — what the runtime gives you for free](#102-stream-fusion-what-the-runtime-gives-you-for-free)
  - [10.3 The real cost of sorted and distinct](#103-the-real-cost-of-sorted-and-distinct)
  - [10.4 Top-N efficiently — a real interview answer](#104-top-n-efficiently-a-real-interview-answer)
  - [10.5 GC impact and object allocation](#105-gc-impact-and-object-allocation)
  - [10.6 Streams vs loops — the real comparison](#106-streams-vs-loops-the-real-comparison)
- [11. Streams vs Loops vs RxJava vs Reactive Streams vs CompletableFuture](#11-streams-vs-loops-vs-rxjava-vs-reactive-streams-vs-completablefuture)
  - [11.1 Streams vs Loops](#111-streams-vs-loops)
  - [11.2 Streams vs RxJava (and Reactor)](#112-streams-vs-rxjava-and-reactor)
  - [11.3 Streams vs Reactive Streams spec (Flow API)](#113-streams-vs-reactive-streams-spec-flow-api)
  - [11.4 Streams vs CompletableFuture](#114-streams-vs-completablefuture)
- [12. Custom Collectors — When the Built-Ins Aren't Enough](#12-custom-collectors-when-the-built-ins-arent-enough)
  - [12.1 Anatomy of a custom collector — Top-N elements](#121-anatomy-of-a-custom-collector-top-n-elements)
  - [12.2 Anatomy — Histogram / frequency counter](#122-anatomy-histogram-frequency-counter)
  - [12.3 Collector characteristics](#123-collector-characteristics)
- [13. Interview Coding Problems with Step-by-Step Solutions](#13-interview-coding-problems-with-step-by-step-solutions)
  - [Problem 1: Group employees by department](#problem-1-group-employees-by-department)
  - [Problem 2: Find the second-highest salary](#problem-2-find-the-second-highest-salary)
  - [Problem 3: Frequency counting (word histogram)](#problem-3-frequency-counting-word-histogram)
  - [Problem 4: Find duplicates in a list](#problem-4-find-duplicates-in-a-list)
  - [Problem 5: Flatten nested lists](#problem-5-flatten-nested-lists)
  - [Problem 6: Convert list to map safely](#problem-6-convert-list-to-map-safely)
  - [Problem 7: Top N elements (efficient)](#problem-7-top-n-elements-efficient)
  - [Problem 8: Nested grouping (department → city → employees)](#problem-8-nested-grouping-department-city-employees)
  - [Problem 9: Partition orders by value, then average each side](#problem-9-partition-orders-by-value-then-average-each-side)
  - [Problem 10: Average salary per department, excluding empties](#problem-10-average-salary-per-department-excluding-empties)
  - [Problem 11: Sum of squares of even numbers](#problem-11-sum-of-squares-of-even-numbers)
  - [Problem 12: Reverse a string with streams](#problem-12-reverse-a-string-with-streams)
  - [Problem 13: Group anagrams](#problem-13-group-anagrams)
- [14. JVM-Level Stream Internals](#14-jvm-level-stream-internals)
  - [14.1 StreamOpFlag — the flag system that drives optimization](#141-streamopflag-the-flag-system-that-drives-optimization)
  - [14.2 The Sink chaining model — concrete trace](#142-the-sink-chaining-model-concrete-trace)
  - [14.3 Stream source handling and the lazy contract](#143-stream-source-handling-and-the-lazy-contract)
  - [14.4 Why streams cannot be reused](#144-why-streams-cannot-be-reused)
- [15. Best Practices, Anti-Patterns, and Debugging](#15-best-practices-anti-patterns-and-debugging)
  - [15.1 Best practices](#151-best-practices)
  - [15.2 Anti-patterns](#152-anti-patterns)
  - [15.3 Debugging streams](#153-debugging-streams)
- [16. Interview Revision Sheet — Memorize Before the Interview](#16-interview-revision-sheet-memorize-before-the-interview)
  - [16.1 One-line definitions](#161-one-line-definitions)
  - [16.2 Most-asked interview questions](#162-most-asked-interview-questions)
  - [16.3 Performance cheat sheet](#163-performance-cheat-sheet)
  - [16.4 Parallel stream cheat sheet](#164-parallel-stream-cheat-sheet)
  - [16.5 Common pitfalls summary](#165-common-pitfalls-summary)
  - [16.6 Best practices summary (the one-page version)](#166-best-practices-summary-the-one-page-version)
- [Closing Thoughts](#closing-thoughts)

---
# 1. Introduction: What Streams Actually Are

A Stream in Java is not a data structure. This is the single most important sentence in this entire document, and it is also the sentence most candidates fail to internalize. A Stream is a description of a computation over a sequence of elements drawn from a source. It stores no data. It owns no memory for elements. It is a thin object that, when finally triggered by a terminal operation, walks a source (a collection, an array, a file, a generator), pushes each element through a pipeline of staged operations, and produces a result or side effect.

When a senior interviewer asks "what is a stream", the answer they are listening for is layered: it is a sequence of elements supporting sequential and parallel aggregate operations, sourced from a Spliterator, executed lazily, with intermediate operations returning new streams and terminal operations triggering traversal. Mention the Spliterator. Mention laziness. Mention that it is not a data structure. That is the answer that moves the conversation forward.

## 1.1 Why Java introduced Streams (Java 8, 2014)

Pre-Java 8 collection processing was verbose, imperative, and bound to external iteration. Consider summing salaries of employees in the engineering department earning more than 100k:

```java
// Pre-Java 8 — imperative, mutable, sequential, hard to parallelize
double total = 0.0;
for (Employee e : employees) {
    if ("ENGINEERING".equals(e.getDepartment()) && e.getSalary() > 100_000) {
        total += e.getSalary();
    }
}
```

This code mixes WHAT (sum engineering salaries above 100k) with HOW (loop, branch, accumulate). To parallelize, the developer must hand-write fork/join logic, deal with thread-safe accumulators, partition the list, manage synchronization. The intent is buried under mechanism. The same logic with streams:

```java
double total = employees.stream()
    .filter(e -> "ENGINEERING".equals(e.getDepartment()))
    .filter(e -> e.getSalary() > 100_000)
    .mapToDouble(Employee::getSalary)
    .sum();
```

Now the intent is explicit. To parallelize, you change `stream()` to `parallelStream()` and the framework distributes work across the common ForkJoinPool. That is the value proposition: declarative intent, internal iteration, and a single API for sequential and parallel execution.

The motivations Oracle architects and the JSR-335 expert group cited at the time:

- Multi-core ubiquity. By 2014 every server had 8+ cores. Java's collection APIs offered no idiomatic way to use them.
- Verbosity of imperative collection processing — the for-loop dominated business logic.
- Lambda expressions (the headline Java 8 feature) needed a target API rich enough to make them worthwhile.
- Bulk-data abstractions in Scala, C# LINQ, Haskell, and functional Java libraries (Guava's FluentIterable) had proven the pattern.
- Internal iteration unlocks optimizations the runtime can perform — fusion, short-circuiting, parallelization — that external iteration forecloses.

## 1.2 Collection vs Stream — the distinction that anchors every other answer

This comparison shows up in roughly 70 percent of Java interviews. Memorize it cold.

- **Storage:** A Collection stores elements; every element occupies memory inside the collection. A Stream stores nothing; it carries a reference to a source and a pipeline.
- **Lifecycle:** A Collection is reusable; iterate it as many times as you want. A Stream is single-use; once a terminal operation runs, the stream is consumed. Calling another operation on it throws `IllegalStateException: stream has already been operated upon or closed`.
- **Iteration:** Collections use external iteration (for, `iterator.next()`); the caller drives the loop. Streams use internal iteration; the library drives the loop and decides scheduling, ordering, and parallelism.
- **Eagerness:** Collections are eager — every element exists right now. Streams are lazy — intermediate operations build a plan, and nothing executes until a terminal operation arrives.
- **Finiteness:** Collections are always finite. Streams can be infinite (`Stream.generate`, `Stream.iterate` without a predicate).
- **Mutation:** Collections support add/remove/clear. Streams do not mutate the source and have no add/remove API.
- **Parallelism:** Collections offer no built-in parallelism. Streams offer `parallel()` / `parallelStream()` with a Spliterator-driven fork/join model.

## 1.3 Internal iteration vs external iteration

External iteration: the client controls the loop. The client decides when to advance, when to stop, what order to visit elements. Every Iterator-based loop and every for-each is external iteration. The compiler/JIT cannot reorder, parallelize, or short-circuit on the client's behalf because it doesn't know the loop body's intent.

Internal iteration: the client hands the library a description of the work (the lambdas), and the library decides scheduling. The library can fuse stages, short-circuit, split work across threads, choose iteration order, and skip the source entirely if a downstream stage proves work is unnecessary. The classic example: `Stream.of(1, 2, 3, 4, 5).filter(x -> x > 2).findFirst()` — the library knows it can stop after finding the first match; no need to look at 4 or 5.

## 1.4 Declarative vs imperative

Imperative code answers HOW. Declarative code answers WHAT. Streams are the declarative cousin of for-loops. The interviewer's follow-up: is declarative always better? No. Declarative code is harder to step through in a debugger, can hide allocation costs, and tempts developers into chains that would be a tight loop in imperative code. The rule of thumb a senior engineer uses: declarative for business logic over collections, imperative for hot inner loops where allocation matters.

## 1.5 Lazy evaluation — the source of most performance wins and most bugs

Intermediate operations do not run when you call them. Calling `filter(p)` returns a new Stream object with the filter stage attached; the predicate `p` has not run on any element. Only when a terminal operation arrives does the pipeline pull elements from the source, push them through each stage, and produce output. This has three enormous consequences.

First, short-circuiting works. `Stream.iterate(1, i -> i + 1).filter(i -> i % 7 == 0).findFirst()` terminates after pulling 7 elements from an infinite source, because `findFirst` tells the pipeline "I only need one".

Second, fusion is possible. The pipeline does not materialize intermediate collections. `stream.filter(p).map(f).filter(q).findAny()` does not create a filtered list, then a mapped list, then a filtered list. It walks each element once through all four stages in turn (or short-circuits).

Third, side effects in intermediate operations may never run. `peek(System.out::println)` on a stream that is never terminated prints nothing. `peek` on a stream terminated by `count()` on a SIZED source may print nothing because the runtime can answer `count()` from the source's size without walking elements. This is a famous interview trap.

```java
// Classic gotcha: peek may not execute
long n = Stream.of("a", "b", "c")
    .peek(System.out::println)   // prints nothing in newer JDKs
    .count();                     // count answered from SIZED source
// Expected: a b c printed. Actual on JDK 9+: nothing printed.
// Why: the count() terminal can be satisfied by Spliterator.estimateSize()
//      when the source has SIZED|SUBSIZED characteristics.
```

## 1.6 Functional programming concepts that streams depend on

- **Higher-order functions:** filter, map, reduce all accept functions as arguments. Java models these via functional interfaces (Predicate, Function, BinaryOperator).
- **Pure functions:** Lambdas passed to intermediate operations should be pure — no side effects, same input → same output. The framework assumes this; violating it breaks parallel execution.
- **Immutability:** Streams don't mutate sources. Don't mutate them yourself from inside a stream lambda (don't write to a shared list from forEach unless it's thread-safe).
- **Function composition:** `Function.andThen`, `Function.compose`, `Predicate.and/or/negate` let you build lambdas from smaller lambdas.
- **Referential transparency:** A pure expression can be replaced by its value with no behavioral change. Streams assume their lambdas are referentially transparent.

---

# 2. Stream Lifecycle, Architecture, and Pipeline Internals

A stream pipeline has three phases: source, zero or more intermediate operations, and exactly one terminal operation. This is not just pedagogy — it is the literal structure inside `java.util.stream.AbstractPipeline`.

## 2.1 The three-phase model

Phase 1, the source, is anything that can produce a Spliterator: a Collection (via `.stream()`), an array (via `Arrays.stream`), a file (`Files.lines`), a generator (`Stream.generate`), or another stream that has been wrapped. The source's responsibility is to expose elements one at a time (`tryAdvance`) or in bulk (`forEachRemaining`), and to optionally split itself for parallel execution (`trySplit`).

Phase 2, intermediate operations, build a chain of pipeline stages. Each call to `filter`, `map`, `sorted`, `peek`, `distinct`, `limit`, `skip`, `takeWhile`, `dropWhile`, or `flatMap` appends a stage. The chain is doubly-linked (previousStage, nextStage references) and each stage carries flags describing how it transforms stream characteristics — for example, `map` clears the SORTED flag because mapping can break ordering, `filter` preserves SIZED-ness as "unknown size" because we don't know how many elements will pass.

Phase 3, the terminal operation, calls one of two methods on the pipeline: `evaluate()` for non-short-circuiting (collect, reduce, count, forEach, toArray, sum), or `evaluateShortCircuit()` for short-circuiting (findFirst, findAny, anyMatch, allMatch, noneMatch, limit when followed by terminal). The terminal builds a Sink chain — a linked list of consumers that mirror the pipeline stages — and pumps the spliterator through it.

## 2.2 The Sink chaining model

Internally, when the terminal operation runs, the pipeline asks each stage to wrap a downstream Sink in its own Sink. This is the actual execution engine. A Sink is essentially a Consumer with three lifecycle methods: `begin(long size)` called before traversal, `accept(T element)` called for each element, and `end()` called after traversal. Sinks also have a `cancellationRequested()` method that short-circuiting operations use.

```java
// Mental model of how filter(p).map(f).forEach(c) executes
//
// Terminal builds the innermost sink (forEach's sink calls c.accept)
// map.opWrapSink wraps it:    new Sink { accept(t) { downstream.accept(f.apply(t)); } }
// filter.opWrapSink wraps it: new Sink { accept(t) { if (p.test(t)) downstream.accept(t); } }
//
// Final chain: source -> filterSink -> mapSink -> forEachSink
// Spliterator.forEachRemaining(filterSink) pumps elements through the whole chain.
// One element, one walk through all stages — no intermediate collection.
```

## 2.3 Stateless vs stateful operations

Stateless operations process one element at a time and require no information about other elements: `filter`, `map`, `flatMap`, `peek`, `mapToInt/Long/Double`. These are cheap to parallelize because each thread can process its chunk independently.

Stateful operations require seeing other elements (or all elements) before producing output: `sorted` (must see all elements to sort them), `distinct` (must remember every element seen), `limit` (must count across elements; in ordered parallel streams this requires coordination), `skip` (same), `takeWhile` and `dropWhile` in ordered streams. Stateful operations create execution barriers — in parallel streams, the pipeline must collect a chunk's elements, hand them to the stateful operation, and only then proceed. This often makes "parallel stream with sorted" no faster than sequential.

## 2.4 Short-circuiting operations

Short-circuiting operations can terminate the pipeline before exhausting the source. The intermediate short-circuiters are `limit` and `takeWhile`. The terminal short-circuiters are `findFirst`, `findAny`, `anyMatch`, `allMatch`, `noneMatch`. Internally, short-circuiting sinks return true from `cancellationRequested()` once they've seen enough, and the pipeline driver checks this between elements. This is what makes `Stream.iterate(0, i -> i+1).filter(i -> i > 1_000_000).findFirst()` complete in microseconds despite the infinite source.

## 2.5 StreamOpFlag — the JVM's internal characteristic system

Inside `java.util.stream.StreamOpFlag`, every pipeline stage carries a bitfield describing the stream's characteristics at that point: DISTINCT, SORTED, ORDERED, SIZED, SHORT_CIRCUIT. Each operation declares how it preserves, clears, or sets these flags. The runtime uses them to skip work — for example, calling `distinct()` on an already-DISTINCT stream becomes a no-op; calling `sorted()` on a SORTED stream is also a no-op.

This is why a senior interview answer always mentions: "the runtime tracks characteristics through the pipeline and can elide redundant stateful operations." That sentence demonstrates you understand internals, not just APIs.

## 2.6 How a terminal operation actually executes

Walk through the lifecycle from source to result, end to end:

1. Pipeline construction: each intermediate operation creates a new AbstractPipeline node, links it to the previous, accumulates flags.
2. Terminal operation called: it asks the pipeline head for a Spliterator (or splits one for parallel).
3. The terminal creates a TerminalOp (a ReduceOp, FindOp, MatchOp, ForEachOp, etc.).
4. The TerminalOp creates its terminal Sink.
5. The pipeline walks backward through stages, asking each to wrap the sink (`opWrapSink`).
6. The pipeline calls `sink.begin(spliterator.estimateSize())`.
7. The pipeline calls `spliterator.forEachRemaining(sink)` (or a cancellation-aware loop for short-circuiting).
8. The pipeline calls `sink.end()`.
9. The TerminalOp extracts and returns the result.

That nine-step dance is the entire Stream API. Everything else is decoration.

---

# 3. Stream Creation — Every Approach, With Tradeoffs

Choosing the right stream source matters more than candidates realize. The source decides Spliterator characteristics, which decide what optimizations the pipeline can apply, which decide whether parallel execution helps. Get the source right and the rest is easy.

## 3.1 Collection.stream() — the default workhorse

```java
List<Order> orders = orderRepository.findRecent();
Stream<Order> s = orders.stream();           // sequential
Stream<Order> ps = orders.parallelStream();  // parallel
```

Internal working: `Collection.stream()` calls `StreamSupport.stream(spliterator(), false)`. The default `Collection.spliterator()` wraps the Iterator and reports SIZED — meaning the size is known up front. ArrayList overrides this to provide an array-backed spliterator that reports SIZED | SUBSIZED | ORDERED — meaning splits are also exactly sized. SUBSIZED is gold for parallel performance because the framework can split work without estimation error.

Performance: ArrayList streams are extremely fast — array access, predictable splits. LinkedList streams are slow — pointer chasing, no SUBSIZED, cache-hostile. HashSet streams have unpredictable splits (hash bucket distribution) and lose ORDERED. TreeSet preserves ORDERED and SORTED.

Interview trap: "Is `Collection.stream()` thread-safe?" The stream is thread-safe to use sequentially, but the source collection must not be structurally modified while the stream is being consumed — doing so throws `ConcurrentModificationException` (late-binding, fail-fast). For concurrent sources, use `ConcurrentHashMap` or wrap with `Collections.synchronizedList` and trust the developer.

## 3.2 Arrays.stream() — the primitive-friendly source

```java
int[] ids = {1, 2, 3, 4, 5};
IntStream is = Arrays.stream(ids);              // IntStream — no boxing
IntStream slice = Arrays.stream(ids, 1, 4);     // range [1, 4)

String[] names = {"Alice", "Bob"};
Stream<String> ns = Arrays.stream(names);       // reference stream
```

This is the only stream-creation API that's overloaded specifically for primitive arrays. Use it for `int[]`, `long[]`, `double[]` — the resulting IntStream/LongStream/DoubleStream avoids all boxing. Reports SIZED | SUBSIZED | ORDERED | IMMUTABLE (when the array isn't shared).

Common mistake: `Arrays.stream(new int[]{1,2,3}).boxed().collect(toList())` is fine but allocates an Integer per element. If downstream only needs an int sum, stay primitive: `Arrays.stream(arr).sum()`.

## 3.3 Stream.of() — quick literal streams

```java
Stream<String> s = Stream.of("a", "b", "c");
Stream<Integer> i = Stream.of(1);  // single-element
Stream<Integer> empty = Stream.empty();

// Common trap:
Stream<int[]> nope = Stream.of(new int[]{1,2,3});  // a stream of ONE int[]
IntStream yes = IntStream.of(1, 2, 3);             // primitive stream of three
```

`Stream.of(T...)` is varargs over reference type. Pass a primitive array and you get a one-element stream containing the array, not a stream of its elements. To unpack a primitive array, use `IntStream.of`, `LongStream.of`, `DoubleStream.of`, or `Arrays.stream`.

## 3.4 Stream.generate() — infinite supplier-driven streams

```java
Stream<UUID> ids = Stream.generate(UUID::randomUUID).limit(100);
Stream<Double> noise = Stream.generate(Math::random).limit(1000);
```

`Stream.generate(Supplier<T>)` produces an unordered, infinite stream. Each invocation of the supplier produces one element. Must be combined with a short-circuiting operation (`limit`, `findFirst`, `anyMatch`) or the terminal will never return.

Critical detail: `generate()` produces UNORDERED streams. This is intentional — order doesn't make sense for a generator. If you parallelStream a `Stream.generate().limit(n)`, the limit's semantics differ from ordered streams: it takes the first n elements observed, not the first n in encounter order.

## 3.5 Stream.iterate() — sequence generators

```java
// Two-arg form: infinite
Stream<Integer> evens = Stream.iterate(0, i -> i + 2).limit(10);

// Three-arg form (Java 9+): bounded — replaces for(init; cond; step)
Stream<Integer> upTo100 = Stream.iterate(0, i -> i < 100, i -> i + 2);

// Fibonacci sequence using iterate over a 2-tuple
Stream.iterate(new long[]{0, 1}, a -> new long[]{a[1], a[0] + a[1]})
      .limit(20)
      .mapToLong(a -> a[0])
      .forEach(System.out::println);
```

`iterate` is ordered (unlike `generate`) — each element depends on the previous, so order is intrinsic. This means iterate-based streams parallelize poorly: each element waits on its predecessor, eliminating splittability. Don't bother making them parallel.

The three-arg form added in Java 9 (init, hasNext, next) is the streams equivalent of a C-style for loop and is often clearer than a two-arg iterate + limit.

## 3.6 Primitive streams — IntStream, LongStream, DoubleStream

```java
IntStream.range(0, 10);             // [0, 10)  exclusive end
IntStream.rangeClosed(1, 10);       // [1, 10]  inclusive end
IntStream.of(1, 2, 3);
IntStream.iterate(0, i -> i + 1);

// Conversions
Stream<Integer> boxed = IntStream.range(0, 10).boxed();
IntStream unboxed = boxed.mapToInt(Integer::intValue);
DoubleStream doubles = IntStream.range(0, 10).asDoubleStream();

// Aggregations — primitive streams have richer terminal ops
IntStream.range(0, 1000).sum();          // long, not int — overflow-safe accumulator
IntStream.range(0, 1000).average();      // OptionalDouble
IntStream.range(0, 1000).summaryStatistics();  // count, sum, min, max, average — one pass
```

Primitive streams are not just a convenience — they are a 3-10x speedup over `Stream<Integer>` in tight loops because they eliminate boxing. Every Integer requires a heap allocation (or hits the Integer cache for -128..127), GC pressure, and pointer dereferences. An `int[]` traversal is cache-friendly; a `List<Integer>` traversal jumps across the heap.

Senior interview trap: when do you NOT prefer a primitive stream? When you need null support (primitives can't be null), when you need to feed into APIs that expect `Stream<T>`, or when the boxing has already happened upstream and you'd just be paying `mapToInt`'s cost without benefit.

## 3.7 BufferedReader.lines() — line-oriented I/O

```java
try (BufferedReader reader = Files.newBufferedReader(Path.of("big.log"))) {
    long errors = reader.lines()
        .filter(line -> line.contains("ERROR"))
        .count();
}
```

`BufferedReader.lines()` returns a `Stream<String>` that lazily pulls lines from the reader. The stream does NOT close the reader — you must use try-with-resources on the reader yourself, or use `Files.lines()` which does.

Memory advantage: this is one of the few real "big data" use cases for streams. A 50 GB log file is processed line-by-line without ever loading more than one line into memory at a time. Pre-streams you would have written a while loop; with streams you get filtering, mapping, grouping for free.

## 3.8 Files.lines() — preferred file-streaming API

```java
// Files.lines uses try-with-resources cleanly
try (Stream<String> lines = Files.lines(Path.of("orders.csv"))) {
    Map<String, Long> byCustomer = lines
        .skip(1)                              // header
        .map(line -> line.split(","))
        .collect(Collectors.groupingBy(
            row -> row[0],
            Collectors.counting()));
}
// Stream auto-closes the underlying file when the try block exits.
```

`Files.lines` opens the file, returns a `Stream<String>`, and registers a close handler that closes the file when the stream is closed. ALWAYS wrap in try-with-resources. Forgetting to close is one of the most common production bugs — you leak file descriptors and the JVM eventually crashes with "Too many open files".

On Java 8 there was a bug where `Files.lines` would map the file via MemoryMappedByteBuffer and could exhaust virtual address space; Java 9+ switched to a BufferedReader-backed implementation that fixed this. If you're stuck on Java 8 and processing huge files, prefer `Files.newBufferedReader().lines()`.

## 3.9 Other creation APIs worth knowing

- **Stream.builder():** when you must conditionally add elements before terminating. `Builder<T> b = Stream.builder(); if (x) b.add(...); Stream<T> s = b.build();`
- **Stream.concat(a, b):** merges two streams. Loses several characteristics; if you concatenate three or more, the depth gets bad. For more than two, collect into a list and re-stream, or use flatMap.
- **Stream.empty():** zero-element stream — useful as a default return.
- **Pattern.splitAsStream(charSequence):** split a string lazily — better than `String.split()` when you don't need the whole array.
- **Random.ints/longs/doubles:** primitive streams of random numbers. `ThreadLocalRandom.current().ints(1000, 0, 100)` gives 1000 random ints in [0,100).
- **Map.entrySet().stream():** the canonical way to stream a Map — Map itself has no `.stream()` method.

---

# 4. Intermediate Operations — Method-by-Method Deep Dive

Every section below follows the same structure: Syntax, Internal working, Time/Memory complexity, Real-world example, Performance notes, Common mistakes, Interview traps, Follow-up questions.

## 4.1 filter(Predicate&lt;T&gt;)

### Syntax

```java
Stream<T> filter(Predicate<? super T> predicate);
```

### Internal working

`filter` is a stateless, intermediate, NON-short-circuiting operation. It attaches a stage whose Sink looks essentially like: `accept(t) { if (predicate.test(t)) downstream.accept(t); }`. No buffering, no state. The output stream loses the SIZED characteristic because the runtime cannot know how many elements will pass.

### Time / memory

Time: O(n) where n is elements upstream — predicate runs once per element. Memory: O(1) — no buffering. Allocation: one Stream object per `filter()` call (cheap); the predicate may capture variables, which is one allocation if not effectively constant.

### Real-world enterprise example

```java
// Fetch high-priority unprocessed alerts from the last hour
List<Alert> urgent = alertService.findAll().stream()
    .filter(a -> a.getSeverity() == Severity.HIGH)
    .filter(a -> a.getStatus() == Status.UNPROCESSED)
    .filter(a -> a.getCreatedAt().isAfter(Instant.now().minus(Duration.ofHours(1))))
    .toList();
```

Production tip: prefer multiple narrow `filter` calls over one filter with a giant compound predicate. Three reasons. First, the JIT inlines small lambdas effectively, so the runtime cost is the same. Second, predicates are easier to read, reorder, and remove individually. Third, you can put cheap predicates first to short-circuit expensive ones — Instant comparisons run in nanoseconds, but a predicate that calls a remote service should always be last.

### Performance considerations

- Predicate ordering matters. Put cheap, high-selectivity predicates first.
- `filter` does NOT reorder; it preserves encounter order. In parallel streams this matters if downstream cares about order.
- Side effects in the predicate break parallel correctness. Predicates must be pure.

### Common mistakes

```java
// MISTAKE 1: modifying state in a predicate
Set<String> seen = new HashSet<>();
stream.filter(s -> seen.add(s))   // WORKS sequentially, BREAKS in parallel
      .forEach(...);              // use stream.distinct() instead

// MISTAKE 2: filter followed by isEmpty/findFirst on a List
boolean any = list.stream().filter(p).findFirst().isPresent();
// Better:
boolean any = list.stream().anyMatch(p);   // clearer intent, identical perf
```

### Interview traps

- "Is filter eager or lazy?" — lazy; intermediate.
- "Does filter modify the source collection?" — never; streams never mutate the source.
- "What characteristics does filter preserve?" — preserves ORDERED, DISTINCT, SORTED; clears SIZED (output size unknown).

### Follow-up questions an interviewer will ask

- How would you filter on multiple criteria efficiently? — chain filters with cheapest first.
- How would you filter using a value computed from each element? — combine with map, or use a single filter with the computation inline; avoid mapping just to discard.
- Can you use filter to do null-checks? — yes: `.filter(Objects::nonNull)`.

## 4.2 map(Function&lt;T,R&gt;)

### Syntax

```java
<R> Stream<R> map(Function<? super T, ? extends R> mapper);
IntStream mapToInt(ToIntFunction<? super T>);
LongStream mapToLong(ToLongFunction<? super T>);
DoubleStream mapToDouble(ToDoubleFunction<? super T>);
```

### Internal working

`map` is stateless, intermediate, non-short-circuiting. Its Sink: `accept(t) { downstream.accept(mapper.apply(t)); }`. The output type changes; the input element is replaced. `map` preserves count (output size = input size) so SIZED carries through. It clears SORTED and DISTINCT because the mapping function might break those properties.

### Time / memory

Time: O(n × cost(mapper)). Memory: O(1) for the stream, but each map call may allocate a new R object per element — heavy mappers can cause GC pressure.

### Real-world example

```java
// Convert domain orders to API DTOs for an HTTP response
List<OrderDto> response = orderRepository.findByCustomerId(custId).stream()
    .map(OrderMapper::toDto)
    .toList();

// Extract primitives — use mapToLong, not map!
long totalCents = orders.stream()
    .mapToLong(Order::getAmountCents)   // LongStream, no boxing
    .sum();
```

### Performance considerations

- If you're mapping to a primitive, use `mapToInt/Long/Double` — `Stream<Integer>.reduce((a,b)->a+b)` is multiple times slower than `IntStream.sum()`.
- Don't chain `map` → `map` when one map could do both. Each map allocates a stage and a sink; not free.
- Heavy mappers (database calls, network calls) should usually NOT be in a stream — use CompletableFuture or a reactive library that handles backpressure.

### Common mistakes

```java
// MISTAKE: using map for side effects
stream.map(item -> { logger.info("saw {}", item); return item; })
      .toList();
// Use peek() for side effects, map() for transformation

// MISTAKE: mapping to a Stream — that's flatMap territory
Stream<Stream<String>> nested = orders.stream().map(o -> o.getItems().stream());
// Wanted Stream<String>? use flatMap.

// MISTAKE: boxing penalty
long sum = ints.stream().map(i -> i * 2).reduce(0L, Long::sum);  // boxes every element
long sum = ints.stream().mapToLong(i -> i * 2L).sum();           // primitive throughout
```

### Interview traps

- "map vs flatMap?" — map is 1-to-1; flatMap is 1-to-many (or 1-to-0). flatMap is the only intermediate operation that can decrease element count besides filter/limit/skip.
- "Does map change the size of the stream?" — no; exactly one output per input.
- "What if the mapper returns null?" — the stream contains nulls. Downstream operations may NPE. Defensively, follow with `.filter(Objects::nonNull)` or use flatMap with Optional.

## 4.3 flatMap(Function&lt;T, Stream&lt;R&gt;&gt;)

### Syntax

```java
<R> Stream<R> flatMap(Function<? super T, ? extends Stream<? extends R>> mapper);
IntStream  flatMapToInt(Function<? super T, ? extends IntStream> mapper);
// Java 16+
<R> Stream<R> mapMulti(BiConsumer<T, Consumer<R>> mapper);   // flatMap without per-element stream allocation
```

### Internal working

`flatMap` is conceptually map followed by concatenation, but its sink is more subtle. For each input element t, flatMap invokes `mapper.apply(t)`, receives a `Stream<R>`, and pushes every element of that stream into the downstream sink. Critically: each per-element stream's pipeline is run, the stream is closed (close handlers run), and the runtime moves on. Output count can be any non-negative number per input.

Famous limitation pre-Java 10: flatMap forces sequential execution of the sub-stream. Even in a parallel outer stream, each sub-stream from flatMap is consumed sequentially. This was relaxed somewhat in later JDKs but flatMap is still a parallel-performance hazard if the per-element streams are large.

Java 16's `mapMulti` was added to address flatMap's allocation overhead. flatMap allocates a Stream object per input element; mapMulti hands the mapper a Consumer and lets it call accept directly — zero allocation, faster on small per-element fan-outs.

### Real-world example

```java
// Flatten a list of orders into a list of all line items
List<LineItem> allItems = orders.stream()
    .flatMap(o -> o.getLineItems().stream())
    .toList();

// Read all lines from all log files in a directory
List<String> allLines;
try (Stream<Path> files = Files.list(logDir)) {
    allLines = files
        .filter(p -> p.toString().endsWith(".log"))
        .flatMap(p -> {
            try { return Files.lines(p); }
            catch (IOException e) { throw new UncheckedIOException(e); }
        })
        .toList();
}

// Optional-with-flatMap pattern (Java 9+)
List<Address> addresses = users.stream()
    .flatMap(u -> u.getPrimaryAddress().stream())   // Optional<Address>::stream
    .toList();
```

### Common mistakes

```java
// MISTAKE: closing a flatMap'd file stream prematurely
try (Stream<String> all = Files.list(dir).flatMap(p -> {
    try (Stream<String> s = Files.lines(p)) { return s; }
    catch (IOException e) { throw new UncheckedIOException(e); }
})) {
    all.forEach(System.out::println);   // FAILS — inner stream already closed
}
// Don't try-with-resources the inner stream; flatMap will close it for you.
```

### Interview traps

- "What's flatMap's parallel behavior?" — outer is parallel, inner is sequential.
- "Stream&lt;Optional&lt;T&gt;&gt; to Stream&lt;T&gt;?" — `flatMap(Optional::stream)`.
- "flatMap vs map().reduce(concat)?" — flatMap is the right tool; reduce-with-concat is O(n²).
- "How is mapMulti different?" — no per-element Stream allocation; cheaper for small fan-outs.

## 4.4 distinct()

### Internal working

Stateful intermediate. In sequential mode, the sink maintains a HashSet and emits an element only on its first occurrence. In parallel ordered mode, distinct uses a LinkedHashSet or equivalent ordered structure and pays a coordination cost to preserve encounter order. In parallel unordered mode, distinct is dramatically faster because it doesn't have to remember which copy of a duplicate it saw first.

### Time / memory

Time: O(n) amortized for hashing. Memory: O(distinct count) — the HashSet grows until traversal ends. This is one of the most memory-expensive intermediate operations on large streams.

Performance tip: if you know the source is already DISTINCT (came from a Set), the runtime tracks this in StreamOpFlag and the `distinct()` call is essentially free. Calling `distinct()` on `hashSet.stream()` returns immediately.

### Real-world & traps

```java
// distinct uses equals/hashCode — your objects must implement them correctly
List<User> uniqueUsers = users.stream().distinct().toList();
// If User doesn't override equals, distinct removes nothing (identity comparison)

// To distinct-by a property, two common patterns:
// 1. Use a TreeSet via toCollection (loses other characteristics):
List<User> uniq = users.stream()
    .collect(Collectors.toMap(User::getEmail, Function.identity(), (a, b) -> a))
    .values().stream().toList();

// 2. Custom distinct-by helper:
static <T> Predicate<T> distinctBy(Function<? super T, ?> keyFn) {
    Set<Object> seen = ConcurrentHashMap.newKeySet();
    return t -> seen.add(keyFn.apply(t));
}
users.stream().filter(distinctBy(User::getEmail)).toList();
```

The `distinctBy` helper above is stateful and is one of the rare cases where putting state in a predicate is acceptable IF you use a concurrent set and accept that ordering is unstable in parallel streams. Many production codebases include exactly this helper.

## 4.5 sorted() and sorted(Comparator)

### Internal working

Stateful intermediate. `sorted()` must collect ALL upstream elements into a buffer, then call `Arrays.sort` (TimSort) on the buffer, then emit elements in order. This forces full materialization — every element in memory at once.

If the upstream is already SORTED (the StreamOpFlag), `sorted()` with the natural order becomes a no-op. If the source is SIZED, the buffer is pre-allocated to the right size. Otherwise it grows dynamically.

### Performance

Time: O(n log n). Memory: O(n) for the buffer. This is one of the heaviest intermediate operations. On a million-element stream of 64-byte objects, sorted needs ~64 MB just for the references plus the underlying objects.

Trap: sorted is a barrier in parallel streams. Even if upstream is parallel, sorted forces collection-then-sort, and downstream is processed in encounter order. Combining sorted with parallel rarely wins.

```java
// Natural order (T must implement Comparable)
List<Integer> asc = nums.stream().sorted().toList();

// Descending using Comparator.reverseOrder()
List<Integer> desc = nums.stream().sorted(Comparator.reverseOrder()).toList();

// Complex comparator chains — enterprise pattern
List<Employee> ranked = employees.stream()
    .sorted(Comparator
        .comparing(Employee::getDepartment)
        .thenComparing(Employee::getSalary, Comparator.reverseOrder())
        .thenComparing(Employee::getName))
    .toList();
```

## 4.6 peek(Consumer&lt;T&gt;)

`peek` is intended for debugging — you observe each element flowing through without changing it. In production code, peek is a code smell. Three reasons.

First, peek's invocation is not guaranteed. The pipeline may elide peek when the terminal operation can answer from source characteristics (count on SIZED, for example). Sequential streams in modern JDKs frequently skip peek for `count()` — a famous and confusing observation.

Second, peek's lambda must be a Consumer — pure-side-effect. Modifying elements is undefined behavior.

Third, in parallel streams, peek's order of invocation is non-deterministic. You can't use it to log "the order we processed" because there is no single order.

```java
// Acceptable: debugging a pipeline interactively
stream
    .peek(x -> System.out.println("before filter: " + x))
    .filter(p)
    .peek(x -> System.out.println("after filter:  " + x))
    .toList();

// NOT acceptable: using peek as a side-effecting stage in production
stream.peek(this::saveToDatabase).toList();   // DON'T. use forEach or a proper consumer.
```

## 4.7 limit(n) and skip(n)

`limit` is short-circuiting; once n elements have passed, downstream gets cancellation. `skip` is stateful and counts elements as they arrive.

Subtle parallel behavior: in ORDERED parallel streams, `limit(n)` must take the FIRST n elements in encounter order. That requires coordination across threads — slower than expected. In UNORDERED streams, `limit(n)` takes ANY n elements — much faster. Use `.unordered()` before `.limit()` in parallel streams when order doesn't matter.

```java
// Pagination over a stream
List<Order> page = orders.stream()
    .sorted(Comparator.comparing(Order::getCreatedAt).reversed())
    .skip(pageNum * pageSize)
    .limit(pageSize)
    .toList();

// Don't paginate huge sources with skip — it still walks every skipped element.
// For real pagination, push the offset into the database query.
```

## 4.8 takeWhile(Predicate) and dropWhile(Predicate) — Java 9+

Both behave differently from filter. `takeWhile` emits elements WHILE the predicate is true, then stops (short-circuits). `dropWhile` skips elements WHILE the predicate is true, then emits everything after — including elements that would have failed the predicate had they appeared earlier.

```java
// takeWhile vs filter — totally different on unsorted data
List<Integer> nums = List.of(1, 2, 3, 10, 4, 5);
nums.stream().takeWhile(n -> n < 5).toList();   // [1, 2, 3]   — stops at 10
nums.stream().filter(n -> n < 5).toList();      // [1, 2, 3, 4, 5]  — looks at all

// Real use: trimming a sorted timeseries to a window
events.stream()
    .sorted(Comparator.comparing(Event::getTimestamp))
    .takeWhile(e -> e.getTimestamp().isBefore(cutoff))
    .toList();
```

Trap: takeWhile and dropWhile depend on encounter order. In an UNORDERED parallel stream they're allowed to behave non-deterministically. Use them on sequential or ORDERED parallel streams.

---

# 5. Terminal Operations — Method-by-Method

Terminal operations trigger pipeline execution and produce a result, a side effect, or void. Every stream must end in exactly one terminal operation; after that the stream is consumed.

## 5.1 collect(Collector) — the universal accumulator

### Syntax

```java
<R, A> R collect(Collector<? super T, A, R> collector);
<R>    R collect(Supplier<R> supplier, BiConsumer<R, T> accumulator, BiConsumer<R, R> combiner);
```

### Internal working

A Collector is a four-method interface: **supplier** (creates an accumulator container), **accumulator** (folds an element into the container), **combiner** (merges two containers — only used in parallel), **finisher** (transforms the container to the result), and **characteristics** (CONCURRENT, UNORDERED, IDENTITY_FINISH).

Sequential execution: supplier creates one container; accumulator runs per element; finisher transforms. Parallel execution: each worker thread has its own container (supplier called multiple times); accumulators run per worker; combiner merges the partial containers; finisher transforms the final merged container. CONCURRENT collectors are special — workers share one container and use concurrent updates, skipping the combiner entirely.

### The Collectors utility class — the methods that matter

```java
// === Basic accumulation ===
toList()                  // List<T> (Java 16+ Stream.toList() does the same)
toUnmodifiableList()      // immutable List
toSet()                   // Set<T> (no order guarantee)
toCollection(supplier)    // any specific collection — toCollection(TreeSet::new)

// === Map accumulation ===
toMap(keyFn, valueFn)                          // throws on duplicate keys
toMap(keyFn, valueFn, mergeFn)                 // resolves duplicates
toMap(keyFn, valueFn, mergeFn, mapSupplier)    // custom map type (e.g., TreeMap)
toUnmodifiableMap(...)

// === Grouping ===
groupingBy(classifier)                                 // Map<K, List<T>>
groupingBy(classifier, downstreamCollector)            // Map<K, R>
groupingBy(classifier, mapFactory, downstreamCollector)

// === Partitioning ===
partitioningBy(predicate)                              // Map<Boolean, List<T>>
partitioningBy(predicate, downstreamCollector)

// === Reduction ===
counting()                          // returns Long
summingInt/Long/Double(mapper)      // sum
averagingInt/Long/Double(mapper)    // average
minBy(comparator), maxBy(comparator)// Optional<T>
summarizingInt/Long/Double(mapper)  // IntSummaryStatistics (count, sum, min, max, avg)

// === String concatenation ===
joining()                           // "abc"
joining(",")                        // "a,b,c"
joining(",", "[", "]")              // "[a,b,c]"

// === Adapters ===
mapping(mapper, downstream)         // map elements before passing to downstream collector
filtering(predicate, downstream)    // filter elements before downstream
collectingAndThen(coll, finisher)   // post-process the result
```

## 5.2 toMap and duplicate key handling — the #1 collect interview topic

`toMap` is a landmine for new developers because the simplest form throws `IllegalStateException` on duplicates. Production code virtually always needs the three-arg form.

```java
// CRASHES if two products share the same SKU
Map<String, Product> bySku = products.stream()
    .collect(Collectors.toMap(Product::getSku, Function.identity()));
// Caused: IllegalStateException: Duplicate key SKU-123

// SAFE: explicit merge function — keep the first, or merge fields, or throw your own error
Map<String, Product> bySku = products.stream()
    .collect(Collectors.toMap(
        Product::getSku,
        Function.identity(),
        (existing, incoming) -> existing));   // keep first

// Real merge: sum quantities of duplicates
Map<String, Integer> totalsBySku = lineItems.stream()
    .collect(Collectors.toMap(
        LineItem::getSku,
        LineItem::getQuantity,
        Integer::sum));

// Custom map type — sorted output
Map<String, Product> sortedBySku = products.stream()
    .collect(Collectors.toMap(
        Product::getSku, Function.identity(),
        (a, b) -> a, TreeMap::new));
```

Two more toMap traps every senior interview hits:

- **Null values:** toMap rejects null VALUES via merge — internally it uses `Map.merge` which throws on null. If your valueFn can return null, you must filter nulls first or use a custom collector. Worth mentioning unprompted in interviews — it shows depth.
- **Null keys:** HashMap allows one null key; TreeMap does not. Be careful about the map supplier.

## 5.3 groupingBy — the multi-tool

`groupingBy` is the workhorse for analytics-style queries. It is structurally a fold: each element is classified into a key, and a downstream collector accumulates the elements per key.

```java
// Simple grouping — Map<Department, List<Employee>>
Map<String, List<Employee>> byDept = employees.stream()
    .collect(Collectors.groupingBy(Employee::getDepartment));

// Count per department
Map<String, Long> countByDept = employees.stream()
    .collect(Collectors.groupingBy(Employee::getDepartment, Collectors.counting()));

// Sum of salaries per department
Map<String, Double> payrollByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.summingDouble(Employee::getSalary)));

// Multi-level grouping (department -> city -> list of employees)
Map<String, Map<String, List<Employee>>> byDeptByCity = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.groupingBy(Employee::getCity)));

// Highest-paid employee per department
Map<String, Optional<Employee>> topByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.maxBy(Comparator.comparingDouble(Employee::getSalary))));

// Strip the Optional with collectingAndThen — common idiom
Map<String, Employee> topByDept2 = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.collectingAndThen(
            Collectors.maxBy(Comparator.comparingDouble(Employee::getSalary)),
            Optional::get)));

// Group employees' NAMES by department (mapping adapter)
Map<String, List<String>> namesByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.mapping(Employee::getName, Collectors.toList())));
```

## 5.4 partitioningBy — the boolean special case

`partitioningBy(predicate)` is a specialization of groupingBy where the key is Boolean. It always produces a Map with exactly two keys, true and false, even if one is empty. This guarantee is its main advantage over groupingBy with a Boolean classifier — the latter can produce a map missing a key entirely.

```java
// Split orders by whether they exceed $1000
Map<Boolean, List<Order>> bigOrSmall = orders.stream()
    .collect(Collectors.partitioningBy(o -> o.getTotal() > 1000));
List<Order> big = bigOrSmall.get(true);     // never null
List<Order> small = bigOrSmall.get(false);  // never null

// Combine with downstream collector
Map<Boolean, Long> countBigSmall = orders.stream()
    .collect(Collectors.partitioningBy(
        o -> o.getTotal() > 1000,
        Collectors.counting()));
```

## 5.5 mapping, filtering, collectingAndThen — the adapter collectors

These three turn collectors from a fixed menu into a composable algebra. Master them and you can express almost any aggregation.

```java
// mapping — transform elements BEFORE downstream collection
Map<String, Set<String>> projectsByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.flatMapping(
            e -> e.getProjects().stream(),
            Collectors.toSet())));

// filtering (Java 9+) — preserves all keys, but only some elements pass to downstream
Map<String, List<Employee>> seniorByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.filtering(e -> e.getSalary() > 100_000, Collectors.toList())));
// Note: departments with zero qualifying employees still appear with an empty list.
// This is the key difference from .filter().collect(groupingBy(...))

// collectingAndThen — post-process the final result
List<String> immutableNames = employees.stream()
    .map(Employee::getName)
    .collect(Collectors.collectingAndThen(
        Collectors.toList(),
        Collections::unmodifiableList));   // wrap in unmodifiable view
```

## 5.6 summarizingInt/Long/Double — one-pass statistics

```java
DoubleSummaryStatistics stats = employees.stream()
    .collect(Collectors.summarizingDouble(Employee::getSalary));
stats.getCount();    // long
stats.getSum();      // double
stats.getMin();      // double
stats.getMax();      // double
stats.getAverage();  // double

// Equivalent on a DoubleStream — usually cheaper
DoubleSummaryStatistics stats2 = employees.stream()
    .mapToDouble(Employee::getSalary)
    .summaryStatistics();
```

One pass, five aggregates, no boxing on the primitive-stream form. This is the right answer when an interviewer asks "how do you compute count, sum, min, max, and average of a list in one go?"

## 5.7 reduce() — the general-purpose fold

### Three overloads

```java
Optional<T> reduce(BinaryOperator<T> accumulator);
T           reduce(T identity, BinaryOperator<T> accumulator);
<U> U       reduce(U identity, BiFunction<U, ? super T, U> accumulator,
                   BinaryOperator<U> combiner);
```

### Internal working

`reduce` folds elements pairwise into a single result. The two-arg form requires an IDENTITY element (a value such that `accumulator(identity, x) == x`). This identity is what allows parallel reduction: each thread starts from the identity, accumulates its chunk, and then the partial results are combined.

The three-arg form is for cases where the result type U differs from the element type T. The accumulator folds a T into a U; the combiner merges two Us. This is the only form that's safely parallelizable when types differ.

```java
// Sum
int sum = nums.stream().reduce(0, Integer::sum);

// Max with no identity — returns Optional
Optional<Integer> max = nums.stream().reduce(Integer::max);

// Concatenate strings (DON'T DO THIS — O(n²) for immutable Strings)
String concat = words.stream().reduce("", String::concat);   // O(n²)
String concat2 = words.stream().collect(Collectors.joining()); // O(n) — correct

// Three-arg form: sum string lengths into an int
int totalLen = words.stream().reduce(
    0,
    (acc, s) -> acc + s.length(),    // BiFunction<Integer, String, Integer>
    Integer::sum);                    // BinaryOperator<Integer> — for parallel
```

### Critical correctness rules

- The identity must be a true identity: `combiner(identity, x) == x` for all x. Violating this makes parallel results non-deterministic.
- The accumulator and combiner must be associative: `(a op b) op c == a op (b op c)`. Subtraction is NOT associative; never reduce with subtraction in parallel.
- Both must be stateless — no captured mutable state.
- When the result type is mutable (like a list), prefer `collect` over `reduce` — collect is designed for mutable accumulation; reduce is for immutable folding.

## 5.8 forEach and forEachOrdered

`forEach` applies a Consumer to each element. In parallel streams, `forEach` does NOT guarantee encounter order — consumers may run concurrently from multiple threads. `forEachOrdered` guarantees encounter order even in parallel, at significant performance cost.

```java
// Sequential — fine
users.stream().forEach(this::sendEmail);

// Parallel — order undefined, but Consumer may be invoked from multiple threads
users.parallelStream().forEach(this::sendEmail);  // emails may interleave

// Parallel with guaranteed order — slow
users.parallelStream().forEachOrdered(this::sendEmail);

// CRITICAL: forEach Consumer must be thread-safe when used on parallel streams
```

Anti-pattern: do not use forEach to populate a collection (`orders.parallelStream().forEach(list::add)` on a non-thread-safe list will corrupt or NPE). Use `.collect(Collectors.toList())` instead, which handles thread-safety via the combiner.

## 5.9 count, min, max, findFirst, findAny, anyMatch, allMatch, noneMatch, toArray

### count()

Returns long. In modern JDKs (9+), `count()` on a SIZED source is answered from the spliterator's `estimateSize` without traversing — even peek and map upstream are skipped. This is a famous gotcha. If you need side effects to run, do not terminate with count().

### min(Comparator) / max(Comparator)

Return `Optional<T>`. Internally a reduction with min/max accumulator. Cheap and parallelizable.

### findFirst() / findAny()

Both short-circuiting. `findFirst` returns the first element in encounter order — in parallel ordered streams it must coordinate across threads to identify the first. `findAny` returns any element — much faster in parallel because the first thread to find a match wins.

```java
// Sequential — these are identical
users.stream().filter(u -> u.isAdmin()).findFirst();  // same
users.stream().filter(u -> u.isAdmin()).findAny();    // same

// Parallel — findAny is faster, findFirst is correct
users.parallelStream().filter(u -> u.isAdmin()).findFirst();  // returns FIRST admin
users.parallelStream().filter(u -> u.isAdmin()).findAny();    // returns SOME admin
```

### anyMatch / allMatch / noneMatch

All short-circuiting predicate terminals returning boolean. anyMatch stops on first true. allMatch stops on first false. noneMatch stops on first true (returns false). All parallelize well — early stopping translates into cancellationRequested across threads.

### toArray() / toArray(IntFunction generator)

```java
Object[] arr1 = stream.toArray();                  // Object[] — usually not what you want
String[] arr2 = stream.toArray(String[]::new);     // typed array — preferred
```

In parallel streams, `toArray` must coordinate to allocate a single contiguous array. It's well-optimized but allocates twice the worst-case memory transiently while merging partial arrays.

---

# 6. Parallel Streams — Done Right

Parallel streams are simultaneously Java's most attractive and most dangerous stream feature. The API surface — change `stream()` to `parallelStream()` — is so small that developers reach for it reflexively. In most real codebases, that's wrong. Parallel streams help on a narrow set of workloads, and on the rest they hurt. A senior engineer's job is to know which is which.

## 6.1 The execution model — ForkJoinPool.commonPool

Parallel streams execute on the **common ForkJoinPool**, a JVM-wide singleton with one worker thread per available CPU minus one. On a 16-core machine, commonPool has 15 worker threads. This pool is SHARED across ALL parallel streams in the JVM, plus `CompletableFuture.runAsync` without an executor, plus any other framework that uses it. That sharing is the first and most important production hazard.

```java
// Configure pool size explicitly (rarely the right answer):
System.setProperty("java.util.concurrent.ForkJoinPool.common.parallelism", "8");

// Run a parallel stream on a CUSTOM pool — submit it as a ForkJoinTask
ForkJoinPool customPool = new ForkJoinPool(4);
try {
    Integer result = customPool.submit(() ->
        bigList.parallelStream().mapToInt(this::heavyCompute).sum()
    ).get();
} finally {
    customPool.shutdown();
}
```

The custom-pool trick is the standard workaround for isolating slow parallel streams from the common pool. Use it for any parallel stream that does I/O or that runs in a server application where polluting commonPool could starve other work.

## 6.2 Work stealing

ForkJoinPool uses a **work-stealing scheduler**. Each worker has its own double-ended queue (deque) of tasks. The worker pushes tasks to and pops them from its own deque (LIFO — recent tasks first, cache-friendly). When a worker's deque is empty, it STEALS tasks from another worker's deque (FIFO — oldest tasks first, larger chunks of work). This is how the pool stays balanced even when subtasks have wildly different costs.

Implication for stream workloads: ForkJoin works best when work CAN BE SPLIT into chunks that can run independently. Recursive halving of an ArrayList stays balanced; iterating a LinkedList one element at a time cannot be split and gives ForkJoin nothing to do.

## 6.3 Spliterator — the data-splitting interface

Spliterator (Splittable Iterator) is the foundation under every stream source. Where Iterator has hasNext/next, Spliterator has:

```java
interface Spliterator<T> {
    boolean tryAdvance(Consumer<? super T> action);
    Spliterator<T> trySplit();
    long estimateSize();
    int characteristics();
    // default: forEachRemaining, hasCharacteristics, getComparator
}
```

`tryAdvance` pulls one element through the consumer if available. `trySplit` attempts to split off a prefix portion into a new Spliterator (returning null if it can't); after split, the original holds the suffix. `estimateSize` returns expected remaining elements (`Long.MAX_VALUE` for unknown). `characteristics` is a bitmask describing the data.

### Characteristics — the eight flags

- **ORDERED:** encounter order is meaningful. List streams are ORDERED; Set streams (HashSet) are not.
- **DISTINCT:** no two elements are equal. Set streams are DISTINCT; List streams are not (unless source is a Set).
- **SORTED:** elements come in sorted order (according to `getComparator()` or natural order). TreeSet, `sorted()` output.
- **SIZED:** estimateSize is an EXACT count. Collections that know their size are SIZED.
- **SUBSIZED:** after a split, BOTH halves are SIZED. Critical for balanced parallel work. ArrayList yes, LinkedList no.
- **NONNULL:** no element is null. Used as an optimization (the runtime can skip null checks).
- **IMMUTABLE:** source cannot change while traversal is in progress.
- **CONCURRENT:** source may be modified concurrently and the spliterator is thread-safe. ConcurrentHashMap.

### Why SUBSIZED matters so much

In ForkJoin parallel execution, the framework calls trySplit recursively to subdivide work. If the source is SIZED|SUBSIZED, each split produces two exactly-sized halves, the framework can predict work duration well, and load balancing is excellent. If the source is SIZED-only (LinkedList), splits produce one Spliterator of unknown size that may contain almost all elements; balance suffers.

If you remember nothing else about parallel streams: use ArrayList or arrays as sources for parallel work. LinkedList, Stream.iterate, BufferedReader.lines, Files.lines, and most I/O-derived streams parallelize POORLY because their spliterators don't split well.

## 6.4 The data-flow for parallel execution

From the pipeline's perspective, parallel terminal evaluation does the following:

1. Get the source spliterator.
2. Recursively trySplit until the chunk sizes hit a target (roughly `estimateSize / (parallelism × 4)`).
3. For each chunk, submit a ForkJoinTask that runs the pipeline against that chunk.
4. Each task creates a local Sink chain, calls forEachRemaining on its chunk, and produces a local result.
5. For reductions/collectors, the combiner merges local results pairwise up the fork tree.
6. For ordered terminals (findFirst, limit, forEachOrdered), additional coordination is required to preserve encounter order.

## 6.5 When parallel streams improve performance

- Source supports efficient splitting (ArrayList, arrays, `IntStream.range`, ConcurrentHashMap).
- Per-element work is CPU-bound and non-trivial (image processing, parsing, math). Rule of thumb: per-element work should take at least microseconds, not nanoseconds.
- Total element count is large (10,000+, usually higher). Below that, ForkJoin overhead exceeds benefit.
- Pipeline has no stateful ordering barriers (sorted, limit on ordered streams).
- Aggregation is associative and reducible (sum, max, count, addToCollection via combiner).
- Stream isn't competing with other work on the common ForkJoinPool.

## 6.6 When parallel streams DEGRADE performance

- LinkedList, Stream.iterate, generator-based sources — bad splitting.
- I/O-bound work — ForkJoin's thread count is sized for CPU, not waiting on network. Blocks workers, starves the pool.
- Small per-element work — overhead of ForkJoin task creation outweighs the parallelism.
- Small streams — under a few thousand elements, sequential is faster.
- Heavy stateful operations (sorted, distinct on large keys) — coordination cost dominates.
- forEachOrdered, limit on ordered streams — these force re-serialization.
- Operations with hidden synchronization — for example, accumulating into a synchronized list. Contention kills throughput.

## 6.7 Stateful lambda dangers — the silent corrupter

This is one of the most asked senior questions: "What's wrong with stateful lambdas in parallel streams?" The answer must be specific.

```java
// BROKEN — multiple threads write to non-thread-safe list
List<Integer> doubled = new ArrayList<>();
nums.parallelStream().forEach(n -> doubled.add(n * 2));
// ArrayList is not thread-safe. Result: lost updates, IndexOutOfBoundsException, NPE.

// FIX 1: thread-safe accumulation via collect (the right answer)
List<Integer> doubled = nums.parallelStream().map(n -> n * 2).toList();

// FIX 2: explicit concurrent collection (last resort)
List<Integer> doubled = Collections.synchronizedList(new ArrayList<>());
nums.parallelStream().forEach(n -> doubled.add(n * 2));
// Still bad — serialization on add() kills parallelism gains.
```

The principle: stream lambdas must be **NON-INTERFERING** and **STATELESS**. Non-interfering means the lambda doesn't modify the stream's source (don't add to the list you're streaming over). Stateless means the lambda's output depends only on its input — no shared mutable state. Violating either in parallel streams produces undefined behavior. The Stream Javadoc literally uses the phrase "undefined behavior".

## 6.8 Benchmarking — measure, don't guess

The only correct way to decide between sequential and parallel is benchmarking. Use JMH (Java Microbenchmark Harness). The naive approach of wrapping `System.nanoTime` around a loop is wrong because the JIT hasn't warmed up, dead-code elimination removes work, and the GC variance dominates.

```java
// JMH sketch
@State(Scope.Benchmark)
public class StreamBench {
    private List<Integer> data;

    @Setup public void setup() {
        data = IntStream.range(0, 1_000_000).boxed().toList();
    }

    @Benchmark public long sequential() {
        return data.stream().mapToLong(this::work).sum();
    }

    @Benchmark public long parallel() {
        return data.parallelStream().mapToLong(this::work).sum();
    }

    private long work(int i) { /* nontrivial CPU work */ return i * i; }
}
```

Production rule: never assume parallel will be faster. Until you have a JMH number proving it on your workload on your hardware, the default is sequential.

---

# 7. Functional Interfaces — The Type System Behind Streams

Every stream lambda is targeted at a functional interface — a single-abstract-method interface in `java.util.function`. Knowing these by name lets you read stream signatures fluently.

## 7.1 The core six

```java
// Function<T, R>: takes T, returns R — used by map, mapping
Function<String, Integer> len = String::length;
len.andThen(i -> i * 2).apply("abc");      // compose forwards
len.compose((Object o) -> o.toString()).apply(42);  // compose backwards
Function.identity();                          // x -> x

// Predicate<T>: takes T, returns boolean — used by filter, allMatch, etc.
Predicate<String> nonEmpty = s -> !s.isEmpty();
Predicate<String> isLong = s -> s.length() > 100;
nonEmpty.and(isLong);
nonEmpty.or(isLong);
nonEmpty.negate();
Predicate.isEqual("target");                 // pre-built equals predicate
Predicate.not(nonEmpty);                      // Java 11+

// Consumer<T>: takes T, returns void — used by forEach, peek
Consumer<String> printer = System.out::println;
printer.andThen(s -> log.info(s));            // chains two consumers

// Supplier<T>: takes nothing, returns T — used by collect, Optional.orElseGet
Supplier<List<String>> listMaker = ArrayList::new;

// UnaryOperator<T>: extends Function<T,T> — used by Stream.iterate
UnaryOperator<Integer> inc = i -> i + 1;

// BinaryOperator<T>: extends BiFunction<T,T,T> — used by reduce
BinaryOperator<Integer> sum = Integer::sum;
BinaryOperator.minBy(Comparator.naturalOrder());
BinaryOperator.maxBy(Comparator.naturalOrder());
```

## 7.2 Primitive specializations — avoid boxing

```java
IntFunction<R>, IntPredicate, IntConsumer, IntSupplier, IntUnaryOperator, IntBinaryOperator
LongFunction<R>, LongPredicate, LongConsumer, LongSupplier, LongUnaryOperator, LongBinaryOperator
DoubleFunction<R>, DoublePredicate, DoubleConsumer, ...

// Conversions between primitive worlds:
ToIntFunction<T>, ToLongFunction<T>, ToDoubleFunction<T>     // T -> primitive
IntToLongFunction, IntToDoubleFunction, LongToIntFunction    // primitive -> primitive
```

Every time you write `.map(x -> x.getCount())` where getCount returns int, the result is a `Stream<Integer>`. Writing `.mapToInt(X::getCount)` instead uses `ToIntFunction<X>` and produces IntStream. Same logic, no boxing, often dramatically faster.

---

# 8. Lambda Internals — invokedynamic and LambdaMetafactory

A lambda is **not** an anonymous inner class. This is the deep-internals question every architect-tier interview eventually asks.

## 8.1 What the compiler emits

When javac compiles a lambda, it does NOT generate an anonymous inner class. Instead it:

- Generates a private synthetic method in the enclosing class containing the lambda body.
- At the lambda's call site, emits an **invokedynamic** bytecode instruction whose bootstrap method is `java.lang.invoke.LambdaMetafactory.metafactory`.
- Passes the target functional interface, the method handle of the synthetic method, captured arguments, and the SAM signature as bootstrap arguments.

At first execution of that call site, the JVM runs the bootstrap. LambdaMetafactory generates (typically via ASM at runtime) a small class implementing the target interface, whose single method calls the synthetic method. The JVM caches the call site so subsequent invocations skip the bootstrap and just call the generated class directly.

Why is this better than anonymous classes? Three reasons. First, no `.class` file is emitted per lambda — startup and footprint shrink. Second, the runtime can choose the implementation strategy (inner class, dynamic proxy, MethodHandle.invoke, even direct inlining) per platform. Third, capture-less lambdas can be cached as singletons; `() -> System.out.println("x")` allocates ONCE for the entire program.

## 8.2 Capturing vs non-capturing lambdas

```java
// Non-capturing — no local variables captured. Generally cached, one allocation total.
Predicate<String> nonEmpty = s -> !s.isEmpty();

// Capturing — pulls in a local or instance variable. Allocated per use site evaluation.
int threshold = 100;
Predicate<Integer> over = n -> n > threshold;     // captures threshold

// In a tight loop, capturing lambdas allocate per iteration:
for (int i = 0; i < N; i++) {
    int local = i * 2;
    list.stream().filter(x -> x > local).count();    // new lambda each iter
}
// Hoist out of the loop, or pass via a parameter the JIT can constant-fold.
```

## 8.3 Effectively final

A lambda can only capture local variables that are final or **effectively final** (never reassigned after initialization). Why? Because the captured value is copied into the lambda instance at capture time. If the original variable changed afterward, the lambda would see a stale copy — confusing and bug-prone. Java side-steps this by forbidding reassignment.

Workaround: capture an array or AtomicInteger if you genuinely need a mutable reference. But if you find yourself doing this inside a stream lambda, you've probably violated statelessness and you should refactor — most likely into a reduce or collect.

## 8.4 Method references — five flavors

```java
ClassName::staticMethod         // Integer::parseInt
instance::instanceMethod        // System.out::println
ClassName::instanceMethod       // String::length      (first arg becomes receiver)
ClassName::new                  // ArrayList::new
Type[]::new                     // String[]::new       (array constructor)
```

Method references compile to identical bytecode as the equivalent lambda, with one optimization: when the target is a direct MethodHandle (like `String::length`), no synthetic method is generated — the call site binds directly to the method. This is slightly faster startup and saves a synthetic method.

---

# 9. Optional with Streams

Optional and Stream pair naturally — both are monadic, both have map/flatMap. Knowing the idioms saves you from null-handling code that has been obsolete since Java 8.

## 9.1 Stream-producing terminals

```java
Optional<T> findFirst();      // first in encounter order (Optional.empty if none)
Optional<T> findAny();        // any matching element
Optional<T> min(Comparator);
Optional<T> max(Comparator);
Optional<T> reduce(BinaryOperator);  // no-identity form
```

## 9.2 Optional.stream() — Java 9+

`Optional.stream()` returns a Stream containing zero or one element. This is the cleanest way to filter out empty optionals when mapping a Stream&lt;T&gt; via a function that returns Optional&lt;R&gt;.

```java
// Stream<Optional<Address>> -> Stream<Address>
List<Address> addresses = users.stream()
    .map(User::findPrimaryAddress)        // Stream<Optional<Address>>
    .flatMap(Optional::stream)            // Stream<Address>   — empties drop out
    .toList();

// Pre-Java 9 equivalent (verbose, allocates more):
List<Address> addresses = users.stream()
    .map(User::findPrimaryAddress)
    .filter(Optional::isPresent)
    .map(Optional::get)
    .toList();
```

## 9.3 Optional anti-patterns

- Never call `.get()` without checking `.isPresent()`. Use `.orElse`, `.orElseGet`, `.orElseThrow`, `.ifPresent`.
- Don't use Optional as a method parameter. It's intended as a return type, period.
- Don't use Optional fields. Serialization breaks; null is fine for fields.
- Don't wrap a collection in Optional — return an empty collection instead. `Optional<List<T>>` is almost always wrong.
- Don't `.map(...).orElse(...)` when `.orElse` alone reads cleaner; don't `.orElse(expensive)` when `.orElseGet` defers the cost.

---

# 10. Performance Optimization — Where the Money Is

Streams are not free. A naive stream pipeline can be 2-5× slower than a hand-rolled loop on tight inner loops. Knowing the cost model lets you write streams that match or beat loops on the hot path.

## 10.1 Boxing and unboxing — the silent tax

Every Integer, Long, Double object is a heap allocation (or a cache hit for boxed -128..127). Streams that pass primitives through `Stream<Integer>` box on entry, unbox at every operation that needs an int, and re-box for downstream stages. On a stream of 10 million ints, the difference between `Stream<Integer>` and IntStream is often 5-10x in throughput and 100x in GC pressure.

```java
// SLOW: 10M boxing allocations + GC
long sum = numbers.stream()
    .filter(n -> n > 0)
    .map(n -> n * 2)
    .reduce(0, Integer::sum);

// FAST: zero boxing — stays primitive end-to-end
long sum = numbers.stream()
    .mapToInt(Integer::intValue)
    .filter(n -> n > 0)
    .map(n -> n * 2)
    .sum();

// FASTER: source-as-primitive
int[] arr = numbers.stream().mapToInt(Integer::intValue).toArray();
long sum = IntStream.of(arr).filter(n -> n > 0).map(n -> n * 2).sum();
```

## 10.2 Stream fusion — what the runtime gives you for free

Stream pipelines are fused: a stream of filter → map → filter → forEach does NOT materialize three intermediate collections. Each element passes through all stages in sequence (per the Sink chain) before the next element is pulled. This is dramatically more memory-efficient than the equivalent Lisp-style nested list operations.

What fusion doesn't do: it doesn't optimize across stateful operations. `sorted()` materializes everything; `distinct()` materializes everything; `collect()` materializes everything. Each is an execution barrier.

## 10.3 The real cost of sorted and distinct

On a million-element stream, `sorted()` allocates an `Object[]` of a million references and runs TimSort — O(n log n) time, O(n) memory. `distinct()` allocates a HashMap entry per unique element. Both are heavy and parallelize poorly. Strategies:

- Push sorting into the data source — `ORDER BY` in SQL, sorted collection, TreeSet.
- Push distinct into the source — Set.
- If you must sort, sort once early and avoid re-sorting. Maintain sorted-ness through map and filter (they preserve order).
- For top-N, never `.sorted().limit(N)`. That sorts everything. Use a bounded priority queue or a custom collector with O(n log N) cost.

## 10.4 Top-N efficiently — a real interview answer

```java
// NAIVE — O(n log n) time, O(n) memory
List<Integer> top10 = nums.stream().sorted(reverseOrder()).limit(10).toList();

// PROPER — O(n log N) time, O(N) memory using a bounded heap
PriorityQueue<Integer> heap = new PriorityQueue<>(10);   // min-heap of size 10
for (int n : nums) {
    if (heap.size() < 10) heap.offer(n);
    else if (n > heap.peek()) { heap.poll(); heap.offer(n); }
}
List<Integer> top10 = new ArrayList<>(heap);
Collections.sort(top10, reverseOrder());

// STREAM-NATIVE top-N via custom collector
// (See chapter 12 for the custom collector implementation.)
```

## 10.5 GC impact and object allocation

Every map, every filter, every `Collectors.toList` allocates. In a tight loop processing millions of small streams (a web server filtering JSON arrays), this adds up to gigabytes of garbage. The JIT can sometimes scalarize tiny short-lived streams away (escape analysis), but never bet on it.

Rules of thumb for low-GC stream code:

- Use primitive streams when possible.
- Avoid creating `Stream<List<X>>` and then flatMap. Pre-flatten if possible.
- Don't stream tiny lists in hot paths. A for-loop over a 3-element list is faster than `.stream()....toList()`.
- Reuse collectors via static finals — `Collectors.toList()` creates a new collector each call, though it's lightweight.
- In server code, use `Stream<T>.toList()` (Java 16+) instead of `.collect(Collectors.toList())` — fewer allocations and the returned list is unmodifiable.

## 10.6 Streams vs loops — the real comparison

Benchmarks on JDK 21 across various shapes give a consistent pattern. On simple primitive accumulation (sum 10M ints), a for-loop on an `int[]` is the fastest baseline. `IntStream.range(0, n).sum()` is within 5-10% (JIT loop-counted stream optimization). `Stream<Integer>.reduce` is 3-5x slower than the loop. The takeaway: at the primitive level, IntStream is fast and idiomatic; at the reference level, loops are still measurably faster but rarely by enough to matter outside hot inner loops.

Where streams definitively win: complex pipelines with grouping, partitioning, multi-level aggregation. Writing that as nested loops is verbose, error-prone, and not faster. `groupingBy + counting` against a 10M-element collection beats the manual HashMap approach by being correct on the first try.

---

# 11. Streams vs Loops vs RxJava vs Reactive Streams vs CompletableFuture

## 11.1 Streams vs Loops

Streams are declarative, lazy, composable, parallelizable. Loops are imperative, eager, mutable, sequential. Choose streams for collection transformations and analytics-style code. Choose loops for hot inner loops and when imperative state machines are clearer (parsing, state-dependent traversal).

## 11.2 Streams vs RxJava (and Reactor)

RxJava's Observable and Reactor's Flux/Mono look superficially like streams but solve a different problem. Streams are **pull-based, finite (usually), in-process, synchronous** (per stage). Reactive streams are **push-based, asynchronous, support backpressure**, and are designed for event streams flowing across system boundaries (network, message bus, GUI events).

Use Stream when the data is in memory or behind a synchronous boundary like a file or a JDBC ResultSet. Use Flux/Observable when the data arrives asynchronously over time and you need backpressure to avoid overwhelming consumers.

## 11.3 Streams vs Reactive Streams spec (Flow API)

The Reactive Streams specification (`java.util.concurrent.Flow` in Java 9+) is the standard contract for async stream processing with backpressure. It defines Publisher, Subscriber, Subscription, Processor. RxJava 3 and Reactor implement this spec. Stream API does **not** — Streams are not reactive and don't implement Flow.

## 11.4 Streams vs CompletableFuture

CompletableFuture is for asynchronous task composition — "run A, then when it completes run B with A's result, then C in parallel with D, then join." Streams are for transforming sequences of data. They're orthogonal and often combined: collect futures into a list, then stream-map them through `.join()` to gather results.

```java
// Streams + CompletableFuture — parallel async I/O
List<CompletableFuture<Order>> futures = orderIds.stream()
    .map(id -> CompletableFuture.supplyAsync(() -> orderService.fetch(id), executor))
    .toList();

List<Order> orders = futures.stream()
    .map(CompletableFuture::join)
    .toList();
// This pattern parallelizes I/O without abusing the common ForkJoinPool.
```

---

# 12. Custom Collectors — When the Built-Ins Aren't Enough

`Collectors.of(supplier, accumulator, combiner, finisher, characteristics)` lets you build any aggregation. Knowing this is an architect-level signal in interviews.

## 12.1 Anatomy of a custom collector — Top-N elements

```java
public static <T> Collector<T, ?, List<T>> toTopN(int n, Comparator<? super T> cmp) {
    return Collector.of(
        // supplier: bounded min-heap
        () -> new PriorityQueue<T>(n, cmp),

        // accumulator: keep largest n
        (heap, t) -> {
            if (heap.size() < n) heap.offer(t);
            else if (cmp.compare(t, heap.peek()) > 0) {
                heap.poll();
                heap.offer(t);
            }
        },

        // combiner: merge two heaps in parallel reduction
        (h1, h2) -> {
            for (T t : h2) {
                if (h1.size() < n) h1.offer(t);
                else if (cmp.compare(t, h1.peek()) > 0) {
                    h1.poll();
                    h1.offer(t);
                }
            }
            return h1;
        },

        // finisher: extract sorted result
        heap -> {
            List<T> out = new ArrayList<>(heap);
            out.sort(cmp.reversed());
            return out;
        }
    );
}

// Usage
List<Employee> top10 = employees.stream()
    .collect(toTopN(10, Comparator.comparingDouble(Employee::getSalary)));
```

## 12.2 Anatomy — Histogram / frequency counter

```java
public static <T> Collector<T, ?, Map<T, Long>> toHistogram() {
    return Collectors.groupingBy(Function.identity(), Collectors.counting());
}

Map<String, Long> wordFreq = sentences.stream()
    .flatMap(s -> Stream.of(s.split("\\s+")))
    .collect(toHistogram());
```

Note: many "custom" collectors are actually compositions of existing ones. Reach for `Collectors.of` only when no composition works.

## 12.3 Collector characteristics

- **CONCURRENT:** a single accumulator can be safely shared across threads (no combiner needed). Used by `toConcurrentMap`. Implies the source must be UNORDERED or the collector explicitly UNORDERED.
- **UNORDERED:** the collection operation does not depend on encounter order. Enables more parallel optimizations.
- **IDENTITY_FINISH:** the accumulator IS the final result; finisher is identity. Skips an allocation.

Most collectors you build will be IDENTITY_FINISH; pass `Collections.singleton(IDENTITY_FINISH)` as the last argument to `Collector.of` when applicable.

---

# 13. Interview Coding Problems with Step-by-Step Solutions

Each problem below appears repeatedly in Java interviews from FAANG to financial firms. Memorize the patterns; understand the tradeoffs.

## Problem 1: Group employees by department

```java
Map<String, List<Employee>> byDept = employees.stream()
    .collect(Collectors.groupingBy(Employee::getDepartment));

// Variant: list of names per department
Map<String, List<String>> namesByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.mapping(Employee::getName, Collectors.toList())));

// Variant: TreeMap (sorted by department name)
Map<String, List<Employee>> sortedByDept = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment, TreeMap::new, Collectors.toList()));
```

## Problem 2: Find the second-highest salary

```java
// Two-pass on a sorted distinct stream
OptionalDouble second = employees.stream()
    .mapToDouble(Employee::getSalary)
    .distinct()
    .boxed()
    .sorted(Comparator.reverseOrder())
    .skip(1)
    .mapToDouble(Double::doubleValue)
    .findFirst();

// O(n) heap-based: maintain top 2
double[] top2 = new double[]{Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY};
for (Employee e : employees) {
    double s = e.getSalary();
    if (s > top2[0]) { top2[1] = top2[0]; top2[0] = s; }
    else if (s < top2[0] && s > top2[1]) { top2[1] = s; }
}
// top2[1] is second-highest (handles ties by tracking strictly less than top)
```

## Problem 3: Frequency counting (word histogram)

```java
Map<String, Long> freq = words.stream()
    .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

// Most-frequent word
Optional<Map.Entry<String, Long>> top = freq.entrySet().stream()
    .max(Map.Entry.comparingByValue());
```

## Problem 4: Find duplicates in a list

```java
// Duplicates = elements that appear more than once
Set<T> duplicates = items.stream()
    .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()))
    .entrySet().stream()
    .filter(e -> e.getValue() > 1)
    .map(Map.Entry::getKey)
    .collect(Collectors.toSet());

// O(n) Set-membership trick
Set<T> seen = new HashSet<>();
Set<T> dups = items.stream()
    .filter(t -> !seen.add(t))     // add returns false if already present
    .collect(Collectors.toSet());
// Caveat: stateful predicate — DO NOT parallelize this without ConcurrentHashMap.newKeySet().
```

## Problem 5: Flatten nested lists

```java
List<List<Integer>> nested = List.of(List.of(1, 2), List.of(3, 4, 5), List.of(6));

List<Integer> flat = nested.stream()
    .flatMap(List::stream)
    .toList();

// Deep flatten (lists of lists of lists)
Stream<Object> deepFlat(Object o) {
    return (o instanceof List<?> l)
        ? l.stream().flatMap(x -> deepFlat(x))
        : Stream.of(o);
}
```

## Problem 6: Convert list to map safely

```java
// Throws on duplicate keys — usually wrong in production
Map<String, Product> bySku = products.stream()
    .collect(Collectors.toMap(Product::getSku, Function.identity()));

// Safe: explicit merge
Map<String, Product> bySku = products.stream()
    .collect(Collectors.toMap(
        Product::getSku, Function.identity(),
        (a, b) -> a));   // keep first

// Safe with logging of conflicts
Map<String, Product> bySku = products.stream()
    .collect(Collectors.toMap(
        Product::getSku, Function.identity(),
        (a, b) -> {
            log.warn("Duplicate SKU {}, keeping first", a.getSku());
            return a;
        }));
```

## Problem 7: Top N elements (efficient)

```java
// Stream-idiomatic but O(n log n)
List<Employee> top3 = employees.stream()
    .sorted(Comparator.comparingDouble(Employee::getSalary).reversed())
    .limit(3)
    .toList();

// O(n log N) via bounded priority queue — see chapter 12 toTopN()
```

## Problem 8: Nested grouping (department → city → employees)

```java
Map<String, Map<String, List<Employee>>> byDeptCity = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.groupingBy(Employee::getCity)));

// Count of employees per (department, city)
Map<String, Map<String, Long>> countByDeptCity = employees.stream()
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.groupingBy(Employee::getCity, Collectors.counting())));
```

## Problem 9: Partition orders by value, then average each side

```java
Map<Boolean, Double> avgByBig = orders.stream()
    .collect(Collectors.partitioningBy(
        o -> o.getTotal() > 1000,
        Collectors.averagingDouble(Order::getTotal)));
double avgBig = avgByBig.get(true);
double avgSmall = avgByBig.get(false);
```

## Problem 10: Average salary per department, excluding empties

```java
Map<String, Double> avg = employees.stream()
    .filter(e -> e.getSalary() > 0)
    .collect(Collectors.groupingBy(
        Employee::getDepartment,
        Collectors.averagingDouble(Employee::getSalary)));

// Skip departments with average below threshold
Map<String, Double> highPaying = avg.entrySet().stream()
    .filter(e -> e.getValue() >= 100_000)
    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
```

## Problem 11: Sum of squares of even numbers

```java
int sum = IntStream.rangeClosed(1, 100)
    .filter(n -> n % 2 == 0)
    .map(n -> n * n)
    .sum();
```

## Problem 12: Reverse a string with streams

```java
String reversed = IntStream.range(0, s.length())
    .map(i -> s.charAt(s.length() - 1 - i))
    .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
    .toString();
// Honestly: new StringBuilder(s).reverse().toString() is better Java.
```

## Problem 13: Group anagrams

```java
Map<String, List<String>> anagrams = words.stream()
    .collect(Collectors.groupingBy(
        w -> w.chars().sorted().collect(
            StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
         .toString()));
```

---

# 14. JVM-Level Stream Internals

## 14.1 StreamOpFlag — the flag system that drives optimization

Inside `java.util.stream.StreamOpFlag`, each operation declares how it transforms three classes of flags: stream characteristics (SIZED, ORDERED, DISTINCT, SORTED), operation traits (SHORT_CIRCUIT), and "is-known"/"is-not" qualifiers per flag. Each flag has four possible states: IS_KNOWN, IS_PRESERVED, IS_CLEARED, IS_INJECTED.

When you build `pipeline.filter(...).sorted().map(...).distinct()`, each stage applies its flag transformation to compute the stream's effective characteristics at that point. The terminal operation reads the final flags to decide whether to bypass work (e.g., `count()` on a SIZED source bypasses traversal entirely).

## 14.2 The Sink chaining model — concrete trace

Trace through `list.stream().filter(p).map(f).collect(toList())`:

- collect's terminal builds a Sink: a ReducingSink that holds the ArrayList being built.
- Pipeline traverses backward: map's stage wraps that sink in a new sink whose `accept(t)` does `downstream.accept(f.apply(t))`.
- filter's stage wraps that in another sink whose `accept(t)` does `{ if (p.test(t)) downstream.accept(t); }`.
- Result: final outer sink. Source spliterator's `forEachRemaining` is called with this outer sink.
- For each element from the source, the chain runs: filter sink, conditionally calls map sink, which calls reducing sink, which adds to the list.
- After traversal, `sink.end()` is called, then collector's finisher unwraps the ArrayList.

This is real Java code; if you decompile `java.util.stream.AbstractPipeline` you'll see exactly this pattern in `opWrapSink` and `wrapAndCopyInto`.

## 14.3 Stream source handling and the lazy contract

A Stream pipeline is essentially a function from Spliterator to Result. Until the terminal runs, the source has not been touched. The lazy contract goes further: the source is only requested at terminal time via the head pipeline's `sourceSpliterator()`. Sources like `Files.lines` and `Stream.generate` produce data on demand and never materialize the full sequence.

## 14.4 Why streams cannot be reused

Each Stream has an internal `linkedOrConsumed` boolean. Calling `.filter()` (intermediate) or `.count()` (terminal) sets it to true, and any further call sees the flag and throws IllegalStateException. The reason is internal complexity: an intermediate-then-second-terminal would require the pipeline to re-traverse the source, but generators, file streams, and many spliterators are single-pass. Rather than partially supporting reuse, the API forbids it cleanly.

```java
Stream<String> s = list.stream().filter(p);
s.count();
s.toList();   // IllegalStateException: stream has already been operated upon or closed
```

---

# 15. Best Practices, Anti-Patterns, and Debugging

## 15.1 Best practices

- Keep lambdas small. Pull complex logic into named methods or method references — improves readability and debuggability.
- Prefer primitive streams (IntStream, LongStream, DoubleStream) for numeric work.
- Use `.toList()` (Java 16+) over `.collect(Collectors.toList())` — fewer characters, unmodifiable result.
- Always provide a merge function to `toMap`. The two-arg form is almost always wrong in production.
- Use try-with-resources for `Files.lines` and any stream backed by a closeable.
- Default to sequential. Only go parallel after measurement justifies it.
- For parallel streams, isolate I/O to a custom ForkJoinPool — never block the common pool.
- Treat stream lambdas as pure functions. No mutation, no side effects, no captured shared state.

## 15.2 Anti-patterns

- Using `forEach` to populate a list. Use `collect`.
- Using `peek` for side effects in production code. Use `forEach` or a proper Consumer stage.
- Calling `.stream()` on a List just to do a `.forEach`. Use `List.forEach` directly.
- Reduce-with-concat for strings: O(n²) in immutable String. Use `Collectors.joining`.
- `Stream<Optional<T>>` + `filter(isPresent)` + `map(get)`: use `flatMap(Optional::stream)`.
- Parallel streams over LinkedList, Stream.iterate, or any source without good splittability.
- Stateful lambdas (capturing mutable collections, AtomicInteger counters) in stream pipelines.
- Stream operations whose only purpose is logging — use a Logger inside a Consumer or just outside the stream.
- Converting back and forth: `list.stream().toList().stream().filter(...).toList()`. Stream once.

## 15.3 Debugging streams

Streams are harder to debug than loops because there's no obvious place to set a breakpoint. Strategies that work:

- Break the chain into stages with intermediate `.toList()` and inspect each. Add stages back once you've localized the bug.
- Use `peek` with a logger temporarily — but remember peek can be elided by `count()`, so terminate with something else while debugging.
- Inspect each lambda in isolation. Pull each into a private method and unit-test it.
- In IntelliJ, the "Stream Trace" debugger view shows element flow through each stage — invaluable. Right-click a breakpoint inside a stream and pick "Stream Debugger".
- For parallel-stream bugs, first run the same pipeline sequentially. If it works sequentially but not in parallel, you have a statefulness/ordering issue.

---

# 16. Interview Revision Sheet — Memorize Before the Interview

## 16.1 One-line definitions

- **Stream:** a sequence of elements supporting sequential and parallel aggregate operations, sourced from a Spliterator, executed lazily.
- **Intermediate operation:** returns a new Stream; lazy.
- **Terminal operation:** triggers execution; returns a non-Stream result.
- **Stateless:** processes elements one at a time, no inter-element memory.
- **Stateful:** must see other elements (sorted, distinct, limit, skip).
- **Short-circuiting:** can terminate early (limit, takeWhile, find*, *Match).
- **Spliterator:** a splittable iterator with characteristics, used as the data source under every stream.
- **Lazy evaluation:** intermediate operations don't run until a terminal arrives.
- **ForkJoinPool:** the thread pool that runs parallel streams; commonPool is JVM-wide and shared.
- **Collector:** a recipe with supplier, accumulator, combiner, finisher, characteristics — the parameter to collect().

## 16.2 Most-asked interview questions

- Difference between Collection and Stream.
- Why are streams lazy? Benefits and risks.
- Difference between `map` and `flatMap`.
- Difference between `filter` and `takeWhile`.
- Difference between `findFirst` and `findAny`.
- How does parallelStream work internally?
- What is a Spliterator? What characteristics does it expose?
- Can a stream be reused? Why not?
- How is a lambda implemented internally? (invokedynamic, LambdaMetafactory.)
- What's wrong with stateful lambdas in parallel streams?
- How does `toMap` handle duplicate keys?
- How would you find the second-highest salary using streams?
- Group employees by department — multiple variants.
- Why is `Stream<Integer>` slower than IntStream?
- When are parallel streams a bad idea?
- Why doesn't peek always execute?
- Difference between `reduce` and `collect`.
- How do `groupingBy` and `partitioningBy` differ?
- Explain `Collector.of` and write a custom collector.
- How does short-circuiting work? At what level?

## 16.3 Performance cheat sheet

- Prefer IntStream / LongStream / DoubleStream over `Stream<Integer/Long/Double>`.
- Order filters cheapest-first to short-circuit expensive predicates.
- Avoid `sorted()` unless required. It's O(n log n) and a parallel barrier.
- Avoid `distinct()` on huge streams. It's O(n) memory.
- Top-N: use a bounded heap, not `sorted().limit(n)`.
- ArrayList streams parallelize well; LinkedList streams don't.
- Use `.toList()` (Java 16+) instead of `.collect(toList())`.
- Don't stream small lists in hot inner loops.
- Use `mapToInt` instead of `map(e -> e.intField).reduce(0, Integer::sum)`.
- Don't call `.stream()` and then immediately collect to the same type.

## 16.4 Parallel stream cheat sheet

- Default: sequential. Parallel only with measurements.
- Good parallel sources: ArrayList, arrays, `IntStream.range`, ConcurrentHashMap.
- Bad parallel sources: LinkedList, `Stream.iterate`, `Files.lines`, `BufferedReader.lines`.
- Don't do I/O in parallel stream lambdas (blocks commonPool).
- Don't mutate shared state. Don't use stateful lambdas.
- Use `forEach` (not `forEachOrdered`) when order doesn't matter — orderedness is expensive.
- Use `findAny` (not `findFirst`) when any match suffices — orderedness coordination is expensive.
- `limit` on parallel ordered streams is expensive. `.unordered().limit()` if order doesn't matter.
- Custom ForkJoinPool for isolation; `submit().get()` pattern.
- Benchmark with JMH. Don't guess.

## 16.5 Common pitfalls summary

- Reusing a consumed stream → IllegalStateException.
- `toMap` with duplicate keys → IllegalStateException.
- `toMap` with null value → NullPointerException.
- `peek` elided by `count()` → side effects don't run.
- Modifying source during stream → ConcurrentModificationException.
- Stateful lambdas in parallel → undefined behavior.
- Reduce with non-associative operator in parallel → wrong results.
- Reduce with wrong identity → wrong results in parallel (multiple identities accumulated).
- Forgetting try-with-resources on `Files.lines` → file descriptor leak.
- Boxing tax on `Stream<Integer>` for numeric work.

## 16.6 Best practices summary (the one-page version)

- Streams describe computation, not data. Treat them as expressions, not loops.
- Lambdas must be pure: stateless, side-effect-free, non-interfering.
- Prefer primitives, prefer composition, prefer collect over reduce for mutable accumulation.
- Use the right source: ArrayList for parallel CPU work, `Files.lines` for big files, IntStream for ranges.
- Always provide explicit merge for `toMap`; always close file-backed streams.
- Default to sequential; go parallel only when benchmarks justify it.
- Read the Javadoc of every Collector you use at least once. The behavior on edge cases (nulls, duplicates) is in there.
- Streams are not a hammer. For complex async, use CompletableFuture or Reactor. For event streams, use Reactive Streams. For hot inner loops, use loops.

---

# Closing Thoughts

The Stream API is the bridge between two eras of Java: the imperative, eager, mutation-heavy collections of Java 1.0-7, and the declarative, lazy, functional style that's become standard in JVM languages and modern Java. Mastering it means understanding both layers — the API you write, and the Spliterator/Sink/ForkJoinPool machinery underneath.

In an interview, the candidate who can move fluidly from "here's how to group employees by department" to "here's why that won't parallelize well over a LinkedList" to "here's the Sink chain that actually executes when collect is called" is the candidate who gets the senior offer. Practice the coding problems. Read `AbstractPipeline.java` once. Run a JMH benchmark on parallel vs sequential. The depth shows.

Good luck.
