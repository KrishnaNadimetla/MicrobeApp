package com.example.solr.parallelfilter;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.util.Bits;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.search.DelegatingCollector;
import org.apache.solr.search.SolrIndexSearcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Buffers doc IDs per leaf during collect(), looks up their unique string field values,
 * then validates them in parallel at finish(), and replays allowed docs to the delegate.
 */
class ParallelValidationCollector extends DelegatingCollector {
  private static final Logger log = LoggerFactory.getLogger(ParallelValidationCollector.class);

  private final ParallelValidationQParser.ParallelValidationQuery query;
  private final SolrIndexSearcher solrSearcher;

  private final Map<LeafReaderContext, List<Integer>> leafToLocalDocs = new HashMap<>();
  private final Map<LeafReaderContext, Integer> leafDocBase = new HashMap<>();
  private LeafReaderContext currentContext;
  private Bits currentLiveDocs;

  private final ExternalValidator validator;
  private final int batchSize;
  private final int threadCount;

  ParallelValidationCollector(ParallelValidationQParser.ParallelValidationQuery query, IndexSearcher searcher) {
    this.query = query;
    this.solrSearcher = (SolrIndexSearcher) searcher;
    this.batchSize = query.getBatchSize();
    this.threadCount = query.getThreadCount();
    ExternalValidator v;
    String validatorClassName = query.getValidatorClassName();
    if (validatorClassName != null && !validatorClassName.isEmpty()) {
      try {
        Class<?> cls = Class.forName(validatorClassName);
        Object inst = cls.getDeclaredConstructor().newInstance();
        if (!(inst instanceof ExternalValidator)) {
          throw new IllegalArgumentException("Validator class does not implement ExternalValidator: " + validatorClassName);
        }
        v = (ExternalValidator) inst;
      } catch (Exception e) {
        throw new RuntimeException("Failed to instantiate validator " + validatorClassName, e);
      }
    } else {
      // Default allow-all validator for demonstration
      v = ids -> new HashSet<>(ids);
    }
    this.validator = v;
  }

  @Override
  public void doSetNextReader(LeafReaderContext context) throws IOException {
    super.doSetNextReader(context);
    this.currentContext = context;
    this.currentLiveDocs = context.reader().getLiveDocs();
    leafDocBase.put(context, context.docBase);
    leafToLocalDocs.computeIfAbsent(context, c -> new ArrayList<>());
  }

  @Override
  public void collect(int doc) throws IOException {
    if (currentLiveDocs != null && !currentLiveDocs.get(doc)) {
      return;
    }
    leafToLocalDocs.get(currentContext).add(doc);
    // Do not call delegate here; we'll replay in finish()
  }

  @Override
  public void finish() throws IOException {
    if (leafToLocalDocs.isEmpty()) {
      return;
    }

    SchemaField uniqueKeyField = solrSearcher.getSchema().getUniqueKeyField();
    if (uniqueKeyField == null) {
      // Fallback to replay all if no unique key available
      replayAll();
      return;
    }

    ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, threadCount));
    List<Future<Set<String>>> futures = new ArrayList<>();

    try {
      // Batch and submit validation tasks
      List<String> buffer = new ArrayList<>(batchSize);
      for (LeafReaderContext leaf : leafToLocalDocs.keySet()) {
        List<Integer> docs = leafToLocalDocs.getOrDefault(leaf, Collections.emptyList());
        for (int localDoc : docs) {
          String id = lookupUniqueValue(leaf, localDoc, uniqueKeyField);
          if (id != null) {
            buffer.add(id);
            if (buffer.size() >= batchSize) {
              futures.add(submitBatch(pool, new ArrayList<>(buffer)));
              buffer.clear();
            }
          }
        }
      }
      if (!buffer.isEmpty()) {
        futures.add(submitBatch(pool, new ArrayList<>(buffer)));
        buffer.clear();
      }

      // Merge allowed IDs
      Set<String> allowedIds = new HashSet<>();
      for (Future<Set<String>> f : futures) {
        try {
          Set<String> part = f.get();
          if (part != null) allowedIds.addAll(part);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("Interrupted while validating", e);
        } catch (ExecutionException e) {
          throw new IOException("Validator failed", e.getCause());
        }
      }

      // Replay docs that are allowed
      for (LeafReaderContext leaf : leafToLocalDocs.keySet()) {
        List<Integer> docs = leafToLocalDocs.getOrDefault(leaf, Collections.emptyList());
        setLeafOnDelegate(leaf);
        for (int localDoc : docs) {
          String id = lookupUniqueValue(leaf, localDoc, uniqueKeyField);
          if (id != null && allowedIds.contains(id)) {
            super.collect(localDoc);
          }
        }
      }
    } finally {
      pool.shutdownNow();
      // Clear buffers to free memory
      leafToLocalDocs.clear();
      leafDocBase.clear();
    }
  }

  private Future<Set<String>> submitBatch(ExecutorService pool, List<String> ids) {
    Callable<Set<String>> task = () -> validator.validateAllowed(ids);
    return pool.submit(task);
  }

  private void setLeafOnDelegate(LeafReaderContext leaf) throws IOException {
    // Ensure delegate has correct leaf context before replaying local doc IDs
    if (this.leafDelegate == null || this.ctx != leaf) {
      super.doSetNextReader(leaf);
    }
  }

  private String lookupUniqueValue(LeafReaderContext leaf, int localDoc, SchemaField uniqueField) throws IOException {
    org.apache.lucene.index.LeafReader reader = leaf.reader();
    // Prefer DocValues if available
    org.apache.lucene.index.SortedDocValues sdv = reader.getSortedDocValues(uniqueField.getName());
    if (sdv != null) {
      if (sdv.advance(localDoc) == localDoc) {
        return sdv.lookupOrd(sdv.ordValue()).utf8ToString();
      }
      return null;
    }
    // Fallback: fetch stored field via global docID
    int globalDoc = leaf.docBase + localDoc;
    org.apache.lucene.document.Document doc = solrSearcher.doc(globalDoc, java.util.Collections.singleton(uniqueField.getName()));
    org.apache.lucene.index.IndexableField f = doc.getField(uniqueField.getName());
    return f != null ? f.stringValue() : null;
  }

  private void replayAll() throws IOException {
    for (LeafReaderContext leaf : leafToLocalDocs.keySet()) {
      List<Integer> docs = leafToLocalDocs.getOrDefault(leaf, Collections.emptyList());
      setLeafOnDelegate(leaf);
      for (int localDoc : docs) {
        super.collect(localDoc);
      }
    }
  }
}