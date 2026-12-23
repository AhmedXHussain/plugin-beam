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
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void realRun() throws Exception {
        var task = RunPipeline.builder()
            .id(IdUtils.create())
            .type(RunPipeline.class.getName())
            .sdk(Property.ofValue(BeamSDK.JAVA))
            .beamRunner(Property.ofValue(BeamRunner.DIRECT))
            .definition(Property.ofValue("pipeline:\n  type: chain\n  transforms:\n    - type: Create\n      config:\n        elements: [1,2,3]\n    - type: LogForTesting\n"))
            .build();
        try {
            task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));
            System.out.println("REALRUN success");
        } catch (Throwable e) {
            for (Throwable t = e; t != null; t = t.getCause()) {
                System.out.println("REALRUN " + t.getClass().getName() + ": " + t.getMessage());
            }
        }
    }
}