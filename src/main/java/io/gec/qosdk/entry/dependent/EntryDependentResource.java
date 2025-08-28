package io.gec.qosdk.entry.dependent;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.dependent.Deleter;
import io.javaoperatorsdk.operator.processing.dependent.Creator;
import io.javaoperatorsdk.operator.processing.dependent.Matcher;
import io.javaoperatorsdk.operator.processing.dependent.Updater;
import io.javaoperatorsdk.operator.processing.dependent.external.PerResourcePollingDependentResource;
import io.gec.qosdk.entry.Entry;
import io.gec.qosdk.entry.domain.KeyValue;
import io.gec.qosdk.entry.domain.KeyValueService;
import io.javaoperatorsdk.operator.api.reconciler.dependent.managed.ConfiguredDependentResource;
import java.time.Duration;

@ApplicationScoped
public class EntryDependentResource
  extends PerResourcePollingDependentResource<KeyValue, Entry>
  implements ConfiguredDependentResource<ResourcePollerConfig>,
              Creator<KeyValue, Entry>,
              Updater<KeyValue, Entry>,
              Deleter<Entry> {

  public static final String NAME = "entry";
  private static final Logger log = LoggerFactory.getLogger(EntryDependentResource.class);

  @Inject
  KeyValueService entryService;

  public EntryDependentResource() {
    super(KeyValue.class);
  }

  @Override
  public void configureWith(ResourcePollerConfig config) {
    if (config != null) {
      setPollingPeriod(Duration.ofSeconds(config.getPollPeriod()));
    }
  }

  @Override
  public Optional<ResourcePollerConfig> configuration() {
    return Optional.of(new ResourcePollerConfig((int) getPollingPeriod().toSeconds()));
  }

  @Override
  public KeyValue desired(Entry primary, Context<Entry> context) {
    return new KeyValue(primary.getMetadata().getName(), primary.getSpec().getValue());
  }

  @Override
  public KeyValue create(KeyValue target, Entry myEntry, Context<Entry> context) {
    log.info("Create entry");
    try {
      return entryService.create(target.getKey(), target.getValue());
    } catch (Exception e) {
      log.error("Error while creating Entry", e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public KeyValue update(KeyValue actual, KeyValue desired, Entry primary, Context<Entry> context) {
    log.info("Update entry");
    try {
      return entryService.update(desired);
    } catch (Exception e) {
      log.error("Error while creating Entry", e);
      throw new RuntimeException(e);
    }
  }

  @Override
  public void delete(Entry primary, Context<Entry> context) {
    log.info("Delete entry");
    try {
      entryService.delete(primary.getMetadata().getName());
    } catch (Exception e) {
      throw new RuntimeException("Error while trying to delete entry", e);
    }
  }


    @Override
    protected Optional<KeyValue> selectTargetSecondaryResource(Set<KeyValue> secondaryResources, Entry primary, Context<Entry> context) {
        return secondaryResources.stream().filter(kv -> kv.getKey().equals(primary.getMetadata().getName())).findFirst();
    }

    @Override
  public Set<KeyValue> fetchResources(Entry primaryResource) {
    log.info("Read entry");
    try {
      Optional<KeyValue> result = entryService.read(primaryResource.getMetadata().getName());
      if (result.isEmpty()) {
        return Collections.emptySet();
      }
      return Set.of(result.get());
    } catch (Exception e) {
      throw new RuntimeException("Error while trying read entry", e);
    }
  }

  // Overriding match() method in case "domain" class has no equal() method
  @Override
  public Matcher.Result<KeyValue> match(KeyValue resource, Entry primary, Context<Entry> context) {
    KeyValue desired = desired(primary, context);
    boolean matches = Objects.equals(resource.getValue(), desired.getValue());
    return Matcher.Result.computed(matches, desired);
  }

}
