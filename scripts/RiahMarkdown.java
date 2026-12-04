import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import org.ohdsi.rabbitInAHat.dataModel.ETL;

/**
 * Rabbit-in-a-Hat v1.0.0 "Generate > ETL Document > Markdown" without clicking through the GUI.
 *
 * <p>Calls the same generator class the GUI uses (org.ohdsi.rabbitInAHat.ETLMarkupDocumentGenerator, package-private,
 * reached by reflection) on an ETL specs file, after discarding the scan report's value counts, so the document
 * holds no data values. The diagrams are drawn with Swing, so it needs a display (a desktop, or xvfb-run on Linux)
 * and a JDK 11+ (single-file source launch).
 *
 * <p>Usage (repository root; Windows uses ';' between class-path entries):
 * <pre>
 *   java -cp "tools/WhiteRabbit_v1.0.0/repo/*" scripts/RiahMarkdown.java \
 *       mappings/rabbit_in_a_hat/mimic_iv_demo_etl_from_specs.json.gz mappings/rabbit_in_a_hat/mimic_iv_demo_md
 * </pre>
 * Then run scripts/sanitize_riah_markdown.py on the output folder, as for a GUI export.
 */
public class RiahMarkdown {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: RiahMarkdown <etl specs .json.gz> <output folder>");
            System.exit(2);
        }
        ETL etl = ETL.fromFile(args[0], ETL.FileFormat.GzipJson);
        etl.discardCounts();  // no scan-report values in the document
        Field shared = Class.forName("org.ohdsi.rabbitInAHat.ObjectExchange").getDeclaredField("etl");
        shared.setAccessible(true);
        shared.set(null, etl);  // the GUI sets this when a file is opened; the diagram panels read it
        Class<?> generator = Class.forName("org.ohdsi.rabbitInAHat.ETLMarkupDocumentGenerator");
        Class<?> type = Class.forName("org.ohdsi.rabbitInAHat.ETLMarkupDocumentGenerator$DocumentType");
        Object markdown = null;
        for (Object c : type.getEnumConstants()) {
            if (((Enum<?>) c).name().equals("MARKDOWN")) {
                markdown = c;
            }
        }
        Constructor<?> ctor = generator.getDeclaredConstructor(ETL.class);
        ctor.setAccessible(true);
        Method generate = generator.getDeclaredMethod("generate", String.class, type);
        generate.setAccessible(true);
        generate.invoke(ctor.newInstance(etl), args[1], markdown);
        System.out.println("Markdown ETL document -> " + args[1]);
    }
}
