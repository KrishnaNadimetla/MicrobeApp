package com.example.solr.parallelfilter;

import java.io.IOException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

public class AllowAllValidator implements ExternalValidator {
  @Override
  public Set<String> validateAllowed(Collection<String> ids) throws IOException {
    return new HashSet<>(ids);
  }
}