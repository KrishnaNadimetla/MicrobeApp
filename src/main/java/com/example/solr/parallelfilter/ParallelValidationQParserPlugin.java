package com.example.solr.parallelfilter;

import org.apache.solr.search.QParser;
import org.apache.solr.search.QParserPlugin;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.request.SolrQueryRequest;

public class ParallelValidationQParserPlugin extends QParserPlugin {
  public static final String NAME = "parallelPostFilter";

  @Override
  public void init(SolrParams args) {
    // no-op
  }

  @Override
  public QParser createParser(String qstr, SolrParams localParams, SolrParams params, SolrQueryRequest req) {
    return new ParallelValidationQParser(qstr, localParams, params, req);
  }
}