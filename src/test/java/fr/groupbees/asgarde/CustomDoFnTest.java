package fr.groupbees.asgarde;

import fr.groupbees.asgarde.transforms.BaseElementFn;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.WithFailures.Result;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.Rule;
import org.junit.Test;

import java.io.Serializable;

/**
 * Contains the tests of the custom DoFn classes based on {@link BaseElementFn}, with the Beam parameters
 * ({@code @Element}, {@code OutputReceiver}, {@code MultiOutputReceiver}) in the process element method.
 */
public class CustomDoFnTest implements Serializable {

    private static final String PARSE = "Parse";

    @Rule
    public transient TestPipeline pipeline = TestPipeline.create();

    @Test
    public void givenDoFnWithElementParameterAndProcessContext_whenApply_thenOutputAndFailure() {
        thenOneOutputAndOneFailure(whenApply(new ElementAndContextFn()));
    }

    @Test
    public void givenDoFnWithElementParameterWithoutProcessContext_whenApply_thenOutputAndFailure() {
        thenOneOutputAndOneFailure(whenApply(new ElementAndMultiOutputFn()));
    }

    private Result<PCollection<Integer>, Failure> whenApply(final BaseElementFn<String, Integer> doFn) {
        final PCollection<String> values = pipeline.apply("Create values", Create.of("1", "not a number"));

        return CollectionComposer.of(values)
                .apply(PARSE, doFn)
                .getResult();
    }

    private void thenOneOutputAndOneFailure(final Result<PCollection<Integer>, Failure> result) {
        PAssert.that(result.output()).containsInAnyOrder(1);
        PAssert.that(result.failures().apply("To step and input", MapElements
                        .into(TypeDescriptors.strings())
                        .via((Failure failure) -> failure.getPipelineStep() + "|" + failure.getInputElement())))
                .containsInAnyOrder(PARSE + "|not a number");

        pipeline.run().waitUntilFinish();
    }

    private static class ElementAndContextFn extends BaseElementFn<String, Integer> {

        @ProcessElement
        public void processElement(@Element String value, OutputReceiver<Integer> out, ProcessContext ctx) {
            try {
                out.output(Integer.parseInt(value));
            } catch (Throwable throwable) {
                outputFailure(ctx, throwable);
            }
        }
    }

    private static class ElementAndMultiOutputFn extends BaseElementFn<String, Integer> {

        @ProcessElement
        public void processElement(@Element String value, MultiOutputReceiver out) {
            try {
                out.get(outputTag).output(Integer.parseInt(value));
            } catch (Throwable throwable) {
                out.get(failuresTag).output(toFailure(value, throwable));
            }
        }
    }
}
