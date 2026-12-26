import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


SCRIPT_PATH = Path(__file__).with_name("generate_descriptors_manifest.py")
SPEC = importlib.util.spec_from_file_location("generate_descriptors_manifest", SCRIPT_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class GenerateDescriptorsManifestTest(unittest.TestCase):
    def test_uses_class_name_when_present(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            transformation_dir = output_dir / "transformation"
            transformation_dir.mkdir()
            (transformation_dir / "io.debezium.ai.embeddings.FieldToEmbeddingOllama.json").write_text(
                json.dumps({
                    "name": "Field to Embedding",
                    "className": "io.debezium.ai.embeddings.FieldToEmbedding",
                    "metadata": {"description": "Embeddings transformation"},
                }),
                encoding="utf-8",
            )

            components = MODULE.build_components(output_dir)

            entry = components["transformation"][0]
            self.assertEqual(entry["class"], "io.debezium.ai.embeddings.FieldToEmbedding")
            self.assertEqual(
                entry["descriptor"],
                "transformation/io.debezium.ai.embeddings.FieldToEmbeddingOllama.json",
            )

    def test_falls_back_to_descriptor_stem_when_class_name_absent(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            transformation_dir = output_dir / "transformation"
            transformation_dir.mkdir()
            (transformation_dir / "io.debezium.example.LegacyTransformation.json").write_text(
                json.dumps({"name": "Legacy Transformation"}),
                encoding="utf-8",
            )

            components = MODULE.build_components(output_dir)

            self.assertEqual(
                components["transformation"][0]["class"],
                "io.debezium.example.LegacyTransformation",
            )


if __name__ == "__main__":
    unittest.main()
