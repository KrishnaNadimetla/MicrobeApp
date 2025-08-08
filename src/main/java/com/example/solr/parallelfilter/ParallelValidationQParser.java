package com.example.solr.parallelfilter;

import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.search.ExtendedQueryBase;
import org.apache.solr.search.PostFilter;
import org.apache.solr.search.QParser;
import org.apache.solr.search.SyntaxError;
import org.apache.solr.common.params.SolrParams;

public class ParallelValidationQParser extends QParser {
  public ParallelValidationQParser(String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest req) {
    super(qstr, localParams, params, req);
  }

  @Override
  public org.apache.lucene.search.Query parse() throws SyntaxError {
    String field = localParams == null ? null : localParams.get("field");
    if (field == null) {
      field = params.get("pf.field", "id");
    }
    int batchSize = params.getInt("pf.batchSize", 256);
    int threads = params.getInt("pf.threads", Math.max(1, Runtime.getRuntime().availableProcessors()));
    String validatorClass = params.get("pf.validatorClass");

    ParallelValidationQuery query = new ParallelValidationQuery(field, batchSize, threads, validatorClass);
    // As required by PostFilter guidance: cost >= 100 and usually not cached
    query.setCost(200);
    query.setCache(false);
    return query;
  }

  static class ParallelValidationQuery extends ExtendedQueryBase implements PostFilter {
    private final String fieldName;
    private final int batchSize;
    private final int threadCount;
    private final String validatorClassName;

    ParallelValidationQuery(String fieldName, int batchSize, int threadCount, String validatorClassName) {
      this.fieldName = fieldName;
      this.batchSize = batchSize;
      this.threadCount = threadCount;
      this.validatorClassName = validatorClassName;
    }

    public String getFieldName() { return fieldName; }
    public int getBatchSize() { return batchSize; }
    public int getThreadCount() { return threadCount; }
    public String getValidatorClassName() { return validatorClassName; }

    @Override
    public org.apache.solr.search.DelegatingCollector getFilterCollector(org.apache.lucene.search.IndexSearcher searcher) {
      return new ParallelValidationCollector(this, searcher);
    }

    @Override
    public String toString(String field) {
      return "ParallelValidationQuery(field=" + fieldName + ", batchSize=" + batchSize + ", threads=" + threadCount + ", validator=" + validatorClassName + ")";
    }
  }
}