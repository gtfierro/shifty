#include <shifty/shifty.hpp>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

int main() {
    constexpr std::string_view shapes = R"(
        @prefix sh: <http://www.w3.org/ns/shacl#> .
        @prefix ex: <http://example.com/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

        ex:PersonShape a sh:NodeShape ;
            sh:targetClass ex:Person ;
            sh:property [
                sh:path ex:name ;
                sh:minCount 1 ;
                sh:datatype xsd:string
            ] .
    )";

    constexpr std::string_view data = R"(
        @prefix ex: <http://example.com/> .
        ex:alice a ex:Person ; ex:name "Alice" .
        ex:bob a ex:Person .
    )";

    shifty::Dataset dataset;
    dataset.load(data);
    assert(dataset.size() == 3);

    const auto select = dataset.query(R"(
        SELECT ?person WHERE {
            ?person a <http://example.com/Person>
        }
        ORDER BY ?person
    )");
    assert(select.kind() == shifty::QueryResultKind::Solutions);
    assert(select.media_type() == "application/sparql-results+json");
    assert(select.data().find("alice") != std::string::npos);
    assert(select.data().find("bob") != std::string::npos);

    const auto ask = dataset.query(R"(
        ASK {
            <http://example.com/alice>
                <http://example.com/name> "Alice"
        }
    )");
    assert(ask.kind() == shifty::QueryResultKind::Boolean);
    assert(ask.boolean_value());

    const auto graph = dataset.query(R"(
        CONSTRUCT {
            ?person <http://example.com/selected> ?person
        }
        WHERE {
            ?person a <http://example.com/Person>
        }
    )");
    assert(graph.kind() == shifty::QueryResultKind::Graph);
    assert(graph.media_type() == "application/n-triples");

    shifty::PreparedValidator validator(shapes);
    assert(validator.diagnostics_json() == "[]");

    // Recursive function failures remain execution errors under both policies.
    {
        shifty::PreparedValidator unsupported(R"(
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.com/> .
            ex:exists a sh:SPARQLFunction ; sh:ask "ASK { FILTER (<http://example.com/exists>()) }" .
            ex:S a sh:NodeShape ; sh:targetNode ex:alice ;
                sh:sparql [ sh:select "SELECT $this WHERE { FILTER (<http://example.com/exists>()) }" ] .
        )");
        for (bool algebra : {false, true}) {
            bool rejected = false;
            try {
                if (algebra) { (void)unsupported.validate_algebra(dataset); }
                else { (void)unsupported.validate(dataset); }
            } catch (const shifty::Error &error) {
                rejected = error.status() == SHIFTY_STATUS_VALIDATION_ERROR;
            }
            assert(rejected);
        }
        shifty::ValidationOptions best_effort;
        best_effort.on_unsupported = shifty::UnsupportedPolicy::Ignore;
        bool rejected = false;
        try { (void)unsupported.validate(dataset, best_effort); }
        catch (const shifty::Error &error) { rejected = error.status() == SHIFTY_STATUS_VALIDATION_ERROR; }
        assert(rejected);
    }

    // A qualifier normalized out of validation still has to execute when a
    // shape map extracts values through it. Negation cannot hide its failure.
    {
        shifty::PreparedValidator lazy(R"(
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.com/> .
            ex:exists a sh:SPARQLFunction ; sh:ask "ASK { FILTER (<http://example.com/exists>()) }" .
            ex:Bad a sh:NodeShape ; sh:not [ sh:sparql [
                sh:select "SELECT $this WHERE { FILTER (<http://example.com/exists>()) }" ] ] .
            ex:S a sh:NodeShape ; sh:targetNode ex:alice ;
                sh:property [ sh:path ex:name ; sh:qualifiedValueShape ex:Bad ] .
        )");
        assert(lazy.validate_algebra(dataset).conforms());
        bool rejected = false;
        try { (void)lazy.shape_map(dataset); }
        catch (const shifty::Error &error) {
            rejected = error.status() == SHIFTY_STATUS_VALIDATION_ERROR;
        }
        assert(rejected);
    }

    // Invalid lowering diagnostics are parse errors, not a partial schema that
    // validation may silently treat as conforming.
    bool invalid_shapes_rejected = false;
    try {
        shifty::PreparedValidator invalid(R"(
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.com/> .
            ex:Invalid a sh:NodeShape ;
                sh:sparql [
                    sh:select "SELECT $this WHERE { $this missing:p ?value }"
                ] .
        )");
    } catch (const shifty::Error &error) {
        invalid_shapes_rejected = true;
        assert(error.status() == SHIFTY_STATUS_PARSE_ERROR);
        assert(std::string(error.what()).find("invalid SPARQL query") != std::string::npos);
    }
    assert(invalid_shapes_rejected);

    const auto validation = validator.validate(dataset);
    assert(validation.diagnostics_json() == "[]");
    assert(!validation.conforms());
    assert(validation.report_turtle().find("ValidationReport") != std::string::npos);
    assert(validation.results_text().find("bob") != std::string::npos);

    // Algebra-path validation: same non-conformance, but as a structured
    // violation/reason tree instead of a W3C sh:ValidationReport graph.
    const auto algebra = validator.validate_algebra(dataset);
    assert(!algebra.conforms());
    assert(algebra.violations().size() == 1);
    const auto &algebra_violation = algebra.violations().front();
    assert(algebra_violation.focus_node == "<http://example.com/bob>");
    assert(algebra_violation.shape_name == "http://example.com/PersonShape");
    assert(algebra_violation.severity == "Violation");
    assert(algebra_violation.reasons.size() == 1);
    assert(algebra_violation.reasons.front().severity == "Violation");
    assert(algebra.results_text().find("bob") != std::string::npos);

    // Annotation pairs retain multiple defaults in reports and algebra results.
    {
        shifty::PreparedValidator annotated(R"(
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix ex: <http://example.com/> .
            ex:S a sh:NodeShape ; sh:targetNode ex:alice ; sh:sparql [
                sh:select "SELECT $this ?score WHERE { BIND(42 AS ?score) }" ;
                sh:resultAnnotation [sh:annotationProperty ex:score],
                    [sh:annotationProperty ex:tag ; sh:annotationValue "one", "two"] ] .
        )");
        const auto annotated_algebra = annotated.validate_algebra(dataset);
        assert(!annotated_algebra.conforms());
        const auto &pairs = annotated_algebra.violations().front().reasons.front().annotations;
        assert(pairs.size() == 3);
        assert(pairs.front().first == "http://example.com/score");
        const auto annotated_report = annotated.validate(dataset);
        assert(annotated_report.report_turtle().find("two") != std::string::npos);
    }

    // Severity threshold (minimum_severity): the lowest result severity that
    // fails validation. Findings below the threshold stay in the report /
    // violation tree; they just don't make conforms() false. A focus node
    // missing two optional fields — one sh:Warning, one sh:Info — exercises all
    // three thresholds on both validate() and validate_algebra().
    constexpr std::string_view sev_shapes = R"(
        @prefix sh:  <http://www.w3.org/ns/shacl#> .
        @prefix ex:  <http://example.com/> .

        ex:SevShape a sh:NodeShape ;
            sh:targetClass ex:SevThing ;
            sh:property [
                sh:path ex:warnField ;
                sh:minCount 1 ;
                sh:severity sh:Warning ;
            ] ;
            sh:property [
                sh:path ex:infoField ;
                sh:minCount 1 ;
                sh:severity sh:Info ;
            ] .
    )";
    constexpr std::string_view sev_data = R"(
        @prefix ex: <http://example.com/> .
        ex:thing a ex:SevThing .
    )";

    shifty::Dataset sev_dataset;
    sev_dataset.load(sev_data);
    shifty::PreparedValidator sev_validator(sev_shapes);

    // Default threshold is Severity::Info, so both findings fail validation.
    {
        shifty::ValidationOptions opts;
        assert(opts.minimum_severity == shifty::Severity::Info);
        assert(!sev_validator.validate(sev_dataset, opts).conforms());
        assert(!sev_validator.validate_algebra(sev_dataset, opts).conforms());
    }
    // At Severity::Warning, the Info finding no longer fails, but the Warning
    // still does.
    {
        shifty::ValidationOptions opts;
        opts.minimum_severity = shifty::Severity::Warning;
        assert(!sev_validator.validate(sev_dataset, opts).conforms());
        assert(!sev_validator.validate_algebra(sev_dataset, opts).conforms());
    }
    // At Severity::Violation, neither finding fails — conforms is true — yet
    // the Warning/Info results are still reported.
    {
        shifty::ValidationOptions opts;
        opts.minimum_severity = shifty::Severity::Violation;

        const auto w3c = sev_validator.validate(sev_dataset, opts);
        assert(w3c.conforms());
        assert(w3c.report_turtle().find("sh:Warning") != std::string::npos);
        assert(w3c.report_turtle().find("sh:Info") != std::string::npos);

        const auto alg = sev_validator.validate_algebra(sev_dataset, opts);
        assert(alg.conforms());
        // Both findings remain in the violation tree despite conforming: one
        // grouped Violation (the named parent shape) carrying one Warning and
        // one Info reason; its own severity is the most severe of the two.
        assert(alg.violations().size() == 1);
        const auto &grouped = alg.violations().front();
        assert(grouped.severity == "Warning");
        assert(grouped.reasons.size() == 2);
        bool saw_warning = false, saw_info = false;
        for (const auto &reason : grouped.reasons) {
            if (reason.severity == "Warning") saw_warning = true;
            if (reason.severity == "Info") saw_info = true;
        }
        assert(saw_warning);
        assert(saw_info);
    }

    // ── multiple shapes / data graphs are unioned ─────────────────────────
    // Two separate shapes documents: one constrains ex:Person (name), the
    // other constrains ex:Widget (label). Two separate data documents hold
    // the instances. Unioning both must enforce both shape sets, mirroring
    // the CLI's repeatable --shapes / --data.
    constexpr std::string_view shapes_a = R"(
        @prefix sh:  <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex:  <http://example.com/> .
        ex:PersonShape a sh:NodeShape ;
            sh:targetClass ex:Person ;
            sh:property [
                sh:path ex:name ;
                sh:minCount 1 ;
                sh:datatype xsd:string
            ] .
    )";
    constexpr std::string_view shapes_b = R"(
        @prefix sh:  <http://www.w3.org/ns/shacl#> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
        @prefix ex:  <http://example.com/> .
        ex:WidgetShape a sh:NodeShape ;
            sh:targetClass ex:Widget ;
            sh:property [
                sh:path ex:label ;
                sh:minCount 1 ;
                sh:datatype xsd:string
            ] .
    )";
    constexpr std::string_view data_a = R"(
        @prefix ex: <http://example.com/> .
        ex:alice a ex:Person ; ex:name "Alice" .
    )";
    constexpr std::string_view data_b = R"(
        @prefix ex: <http://example.com/> .
        ex:widget a ex:Widget ; ex:label "widget" .
    )";
    constexpr std::string_view data_broken_widget = R"(
        @prefix ex: <http://example.com/> .
        ex:widget a ex:Widget .
    )";

    // Dataset unions repeated loads (the data-graph side of multi-source).
    shifty::Dataset multi_data;
    multi_data.load(data_a);
    multi_data.load(data_b);
    assert(multi_data.size() == 4);  // 2 + 2 triples

    // from_memory: union two in-memory shapes docs.
    const std::vector<std::string_view> shapes_docs{shapes_a, shapes_b};
    shifty::PreparedValidator multi_validator =
        shifty::PreparedValidator::from_memory(shapes_docs);
    assert(multi_validator.diagnostics_json() == "[]");
    assert(multi_validator.validate(multi_data).conforms());

    // Dropping the widget label now violates the unioned WidgetShape.
    shifty::Dataset broken_data;
    broken_data.load(data_a);
    broken_data.load(data_broken_widget);
    assert(!multi_validator.validate(broken_data).conforms());

    // from_files: union two shape files written to the temp directory.
    const auto write_tmp = [](const char *name, std::string_view body) {
        auto path = std::filesystem::temp_directory_path() / name;
        std::ofstream out(path);
        out.write(body.data(), static_cast<std::streamsize>(body.size()));
        out.close();
        return path;
    };
    const auto shapes_a_path = write_tmp("shifty_smoke_a.ttl", shapes_a);
    const auto shapes_b_path = write_tmp("shifty_smoke_b.ttl", shapes_b);
    const std::vector<std::filesystem::path> shape_paths{
        shapes_a_path, shapes_b_path};
    shifty::PreparedValidator file_validator =
        shifty::PreparedValidator::from_files(shape_paths);
    assert(file_validator.validate(multi_data).conforms());
    std::filesystem::remove(shapes_a_path);
    std::filesystem::remove(shapes_b_path);

    // ── shape-map v2: typed key -> value bindings ────────────────────────
    // Typed Key -> Binding pairs with cardinality, sh:name via name_paths, and
    // value_paths annotations on bound values.
    constexpr std::string_view smap_shapes = R"(
        @prefix sh:  <http://www.w3.org/ns/shacl#> .
        @prefix brick: <https://brickschema.org/schema/Brick#> .
        @prefix demo: <urn:shifty-smoke/> .
        @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

        demo:ZoneShape a sh:NodeShape ;
            sh:targetClass brick:HVAC_Zone ;
            sh:property [
                sh:path brick:hasPoint ;
                sh:name "zone temperature point" ;
                sh:qualifiedValueShape [ sh:class brick:Zone_Air_Temperature_Sensor ] ;
                sh:qualifiedMinCount 1 ;
                sh:qualifiedMaxCount 1
            ] ;
            sh:property [
                sh:path brick:hasPart ;
                sh:qualifiedValueShape [ sh:class brick:Space ] ;
                sh:qualifiedMinCount 1
            ] .
        demo:VavShape a sh:NodeShape ;
            sh:targetClass brick:Terminal_Unit ;
            sh:property [
                sh:path brick:hasPoint ;
                sh:qualifiedValueShape [ sh:node demo:heating-coil ] ;
                sh:qualifiedMinCount 1
            ] .
        demo:heating-coil a sh:NodeShape ;
            sh:targetClass brick:Heating_Coil ;
            sh:property [
                sh:path brick:hasPoint ;
                sh:qualifiedValueShape [ sh:class brick:Position_Command ] ;
                sh:qualifiedMinCount 1
            ] .
        demo:OptionalShape a sh:NodeShape ;
            sh:targetClass brick:Optional_Host ;
            sh:property [
                sh:path brick:hasPoint ;
                sh:name "optional point" ;
                sh:qualifiedValueShape [ sh:class brick:Zone_Air_Temperature_Sensor ]
            ] .
    )";
    constexpr std::string_view smap_data = R"(
        @prefix brick: <https://brickschema.org/schema/Brick#> .
        @prefix demo: <urn:shifty-smoke/> .

        demo:zone1 a brick:HVAC_Zone ;
            brick:hasPoint demo:temp_sensor ;
            brick:hasPart demo:space1 .
        demo:temp_sensor a brick:Zone_Air_Temperature_Sensor .
        demo:space1 a brick:Space .
        demo:vav1 a brick:Terminal_Unit ;
            brick:hasPoint demo:coil .
        demo:coil a brick:Heating_Coil ;
            brick:hasPoint demo:cmd .
        demo:cmd a brick:Position_Command .
        demo:optional_host a brick:Optional_Host ;
            brick:hasPoint demo:optional_sensor .
        demo:optional_sensor a brick:Zone_Air_Temperature_Sensor .
    )";

    shifty::Dataset smap_dataset;
    smap_dataset.load(smap_data);
    shifty::PreparedValidator smap_validator(smap_shapes);
    // The shape map itself: typed keys with qualifiers, cardinality/severity
    // read from the source constraints, and sh:name via name_paths.
    shifty::ShapeMapOptions smap_options;
    smap_options.name_paths = {"sh:name"};
    smap_options.shape_names = {
        "urn:shifty-smoke/ZoneShape",
        "urn:shifty-smoke/VavShape",
        "urn:shifty-smoke/OptionalShape",
    };
    const auto smap = smap_validator.shape_map(smap_dataset, smap_options);

    assert(smap.conforms());
    assert(smap.total_mappings() == 3);  // zone1 + vav1 + optional_host
    assert(smap.shape_names().size() == 3);

    const auto &zone_mappings =
        smap.mappings("urn:shifty-smoke/ZoneShape");
    assert(zone_mappings.size() == 1);
    const auto &zone = zone_mappings.front();
    assert(zone.conforms());
    assert(zone.focus() == "<urn:shifty-smoke/zone1>");
    assert(zone.size() == 2);

    // The zone temperature point binding: qualified via Cls, sh:name carried,
    // cardinality from the source constraint, and typed Term values.
    const auto &temp = zone.by_name("zone temperature point");
    assert(temp.ok());
    assert(temp.status() == shifty::BindingStatus::Bound);
    assert(temp.qualifier().has_value());
    assert(temp.qualifier()->kind() == shifty::QualifierKind::Cls);
    assert(temp.qualifier()->iri() ==
           "https://brickschema.org/schema/Brick#Zone_Air_Temperature_Sensor");
    assert(temp.min().has_value() && *temp.min() == 1);
    assert(temp.max().has_value() && *temp.max() == 1);
    assert(temp.expects_single());
    assert(temp.values().size() == 1);
    const auto &temp_value = temp.values().front();
    assert(temp_value.is_iri());
    assert(temp_value.value() == "urn:shifty-smoke/temp_sensor");
    assert(temp_value.n3() == "<urn:shifty-smoke/temp_sensor>");
    assert(temp.missing() == 0);

    // The zone hasPart binding: not named, but bound with the Space class.
    const shifty::Binding *space = nullptr;
    for (const auto &binding : zone.bindings()) {
        if (binding.path().has_value() &&
            binding.path()->kind() == shifty::PathKind::Pred &&
            binding.path()->iri() ==
                "https://brickschema.org/schema/Brick#hasPart") {
            space = &binding;
        }
    }
    assert(space != nullptr);
    assert(space->ok());
    assert(space->values().size() == 1);

    // Key str() renders path->qualifier.
    const auto &space_binding = *space;
    assert(space_binding.key().str().find("hasPart") != std::string::npos);
    assert(space_binding.key().path().has_value());
    assert(space_binding.key().path()->str(false) ==
           "<https://brickschema.org/schema/Brick#hasPart>");

    // A singleton optional qualified slot still carries its sh:name and
    // extracts its qualifying values after validation normalizes it to Top.
    const auto &optional_mappings =
        smap.mappings("urn:shifty-smoke/OptionalShape");
    assert(optional_mappings.size() == 1);
    const auto &optional = optional_mappings.front();
    const auto &optional_point = optional.by_name("optional point");
    assert(optional_point.ok());
    assert(optional_point.values().size() == 1);
    assert(optional_point.values().front().value() ==
           "urn:shifty-smoke/optional_sensor");

    // The vav mapping: a ShapeRef qualifier (sh:node demo:heating-coil).
    const auto &vav_mappings =
        smap.mappings("urn:shifty-smoke/VavShape");
    assert(vav_mappings.size() == 1);
    const auto &vav = vav_mappings.front();
    assert(vav.conforms());
    assert(vav.bindings().size() == 1);
    const auto &coil = vav.bindings().front();
    assert(coil.ok());
    assert(coil.qualifier().has_value());
    assert(coil.qualifier()->kind() == shifty::QualifierKind::ShapeRef);
    assert(coil.qualifier()->iri() == "urn:shifty-smoke/heating-coil");
    assert(coil.values().size() == 1);
    assert(coil.values().front().value().find("coil") != std::string::npos);

    // to_json gives the plain summary.
    const auto &summary = smap.to_json();
    assert(summary.find("conforms") != std::string::npos);
    assert(summary.find("zone temperature point") != std::string::npos);

    // Default ShapeMapOptions::name_paths tries sh:name then rdfs:label, and
    // Mapping::conforms() honours minimum_severity.
    {
        shifty::PreparedValidator label_validator(R"(
            @prefix sh: <http://www.w3.org/ns/shacl#> .
            @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
            @prefix ex: <urn:shifty-smoke-label/> .

            ex:S a sh:NodeShape ;
                sh:targetClass ex:T ;
                sh:property [
                    sh:path ex:p ;
                    rdfs:label "fallback label" ;
                    sh:minCount 1 ;
                    sh:severity sh:Warning
                ] .
        )");
        shifty::Dataset label_data;
        label_data.load("@prefix ex: <urn:shifty-smoke-label/> . ex:x a ex:T .");

        shifty::ShapeMapOptions default_opts;
        default_opts.run_inference = false;
        const auto strict_map = label_validator.shape_map(label_data, default_opts);
        assert(!strict_map.conforms());
        const auto &strict_mapping = strict_map.mappings("urn:shifty-smoke-label/S").front();
        assert(!strict_mapping.conforms());
        const auto &labeled_binding = strict_mapping.by_name("fallback label");
        assert(!labeled_binding.ok());

        shifty::ShapeMapOptions threshold_opts;
        threshold_opts.run_inference = false;
        threshold_opts.minimum_severity = shifty::Severity::Violation;
        const auto lenient_map = label_validator.shape_map(label_data, threshold_opts);
        assert(lenient_map.conforms());
        const auto &lenient_mapping = lenient_map.mappings("urn:shifty-smoke-label/S").front();
        assert(lenient_mapping.conforms());
        assert(!lenient_mapping.by_name("fallback label").ok());
    }

    return 0;
}
