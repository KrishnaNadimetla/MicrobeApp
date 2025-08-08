package com.example.solr.parallelfilter;

import java.io.IOException;
import java.util.Collection;
import java.util.Set;

public interface ExternalValidator {
  /**
   * Validate a batch of unique string IDs, returning the subset that are allowed.
   */
  Set<String> validateAllowed(Collection<String> ids) throws IOException;
}