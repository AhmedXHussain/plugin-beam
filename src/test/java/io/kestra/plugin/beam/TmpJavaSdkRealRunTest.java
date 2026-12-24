package io.kestra.plugin.beam;

import java.util.Map;
import java.util.concurrent.Callable;

import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.YamlTransform;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

@KestraTest
class TmpJavaSdkRealRunTest {
    private static final String CHAIN = "type: chain\ntransforms:\n  - type: Create\n    config:\n      elements: [1,2,3]\n  - type: LogForTesting\n";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void realRun() {
        // Beam alone, without the new check: can any YAML definition run on the Java DirectRunner?
        report("DIRECT-EMPTY", () -> direct("type: composite\ntransforms: []\n"));
        report("DIRECT-CREATE-ONLY", () -> direct("type: Create\nconfig:\n  elements: [1,2,3]\n"));
        report("DIRECT-CHAIN", () -> direct(CHAIN));
        // The task itself on embedded Flink, with and without the pipeline key
        report("FLINK-LOCAL-WITHOUT-KEY", () -> flink(CHAIN));
        report("FLINK-LOCAL-WITH-KEY", () -> flink("pipeline:\n" + CHAIN.indent(2)));
    }

    private static Object direct(String definition) {
        var options = PipelineOptionsFactory.create();
        options.setRunner(DirectRunner.class);
        var pipeline = Pipeline.create(options);
        pipeline.apply("yaml", YamlTransform.source(definition));
        return pipeline.run().waitUntilFinish();
    }

    private Object flink(String definition) throws Exception {
        var task = RunPipeline.builder()
            .id(IdUtils.create())
            .type(RunPipeline.class.getName())
            .sdk(Property.ofValue(BeamSDK.JAVA))
            .beamRunner(Property.ofValue(BeamRunner.FLINK))
            .runnerConfig(Property.ofValue(Map.of("executionMode", "[local]", "parallelism", 1)))
            .definition(Property.ofValue(definition))
            .build();
        return "exitCode " + task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())).getExitCode();
    }

    private static void report(String name, Callable<Object> run) {
        try {
            System.out.println("REALRUN " + name + " SUCCESS " + run.call());
        } catch (Throwable e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                var lines = (t.getClass().getName() + ": " + t.getMessage()).lines().toList();
                System.out.println("REALRUN " + name + " FAILED " + lines.getFirst() + (lines.size() > 1 ? " ... " + lines.getLast() : ""));
            }
        }
    }
}