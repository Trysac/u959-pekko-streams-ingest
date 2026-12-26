package io.github.trysac.pekko_streams_ingest

import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Property-based tests of the ingestion settings. */
class IngestConfigPropertiesSuite extends munit.ScalaCheckSuite {

  property("IngestConfig.validated accepts positive parameters and rejects non-positive ones") {
    forAll(Gen.choose(1, 10000), Gen.choose(1, 10000), Gen.choose(-100, 0)) {
      (pos1: Int, pos2: Int, bad: Int) =>
        val valid = IngestConfig.validated(
          chunkSize = pos1,
          maxLineBytes = pos2,
          batchMaxRecords = pos1,
          batchMaxBytes = pos2.toLong,
          parallelism = 2,
          maxErrors = 5L,
        )
        assertEquals(valid.chunkSize, pos1)
        val err = intercept[IngestException] {
          IngestConfig.validated(chunkSize = bad)
        }
        assertEquals(err.code, "invalid_config")
    }
  }
}
