# Parallel PostFilter Plugin

A Solr PostFilter that buffers matched doc IDs per-leaf and validates them in parallel threads during finish(), replaying only documents allowed by an external validator.

## Build

Requires Maven on your build host.

```
mvn -DskipTests package
```

The resulting jar is under `target/`.

## Install

- Copy the jar into your Solr core or shared lib path (e.g. `server/solr/lib` or core `lib`).
- Register the plugin in `solrconfig.xml`:

```xml
<queryParser name="parallelPostFilter" class="com.example.solr.parallelfilter.ParallelValidationQParserPlugin"/>
```

## Use

Add the post filter using `{!parallelPostFilter ...}` in `fq` (recommended) or `q`.

Parameters:
- `field`: optional. Field name to extract unique values for validation (defaults to uniqueKey or `id`).
- `pf.field`: same as `field` (alternate param name).
- `pf.batchSize`: batch size for validator calls (default 256).
- `pf.threads`: number of threads for parallel validation (default CPU count).
- `pf.validatorClass`: fully qualified class implementing `com.example.solr.parallelfilter.ExternalValidator`.

Example:

```
fq={!parallelPostFilter field=id pf.batchSize=512 pf.threads=8 pf.validatorClass=com.acme.AllowlistValidator}
```

Implement `ExternalValidator`:

```java
public class AllowlistValidator implements ExternalValidator {
  public Set<String> validateAllowed(Collection<String> ids) {
    // return subset allowed by your external system
  }
}
```

Notes:
- Uses `DelegatingCollector.finish()` to batch and parallelize.
- Doc IDs are buffered per-leaf and replayed with the proper leaf context.