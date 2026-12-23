package io.kestra.plugin.beam;

import java.util.Map;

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
        run("WITH-PIPELINE-KEY", "pipeline:\n" + CHAIN.indent(2));
        run("WITHOUT-PIPELINE-KEY", CHAIN);
    }

    private void run(String name, String definition) {
        var task = RunPipeline.builder()
            .id(IdUtils.create())
            .type(RunPipeline.class.getName())
            .sdk(Property.ofValue(BeamSDK.JAVA))
            .beamRunner(Property.ofValue(BeamRunner.DIRECT))
            .definition(Property.ofValue(definition))
            .build();
        try {
            var output = task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));
            System.out.println("REALRUN " + name + " success exitCode=" + output.getExitCode());
        } catch (Throwable e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                (t.getClass().getName() + ": " + t.getMessage()).lines()
                    .forEach(line -> System.out.println("REALRUN " + name + " " + line));
            }
        }
    }
}