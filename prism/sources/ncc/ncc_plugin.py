"""
ncc_plugin.py - NCC source plugin. Uses YOUR existing code unchanged:
    beam_ber_asn_decoder.AsnDecodeDoFn / decode_bytes_to_dicts   (BER/ASN.1 decoder)
    transform_loader.load_transform                             (the transformation CODE, read from the table for the version the job was launched with)

Differences from the old pipeline_ncc.py flow:
  * archives (.gz/.zip/.tar...) are read IN MEMORY here - no extracted copy is written
    back to the input folder, and nothing is moved/deleted by Dataflow.
    (The orchestrator moves the archive only after the file is committed.)
  * decoder runs with required_fields=None (ALL decoded fields).
  * NCC files are a binary mix (file header + a 5-byte header before every ASN.1 record). The header layout below is applied in decode()
    (AsnDecodeDoFn.process does this in the old pipeline, but PRISM does not call process, so decode() has to).
  * decoder runs in strict mode: a bad record raises instead of silently truncating the file.
"""
import bz2
import gzip
import io
import logging
import lzma
import os
import tarfile
import zipfile
from datetime import datetime

from apache_beam.io.filesystem import CompressionTypes
from apache_beam.io.filesystems import FileSystems

from beam_ber_asn_decoder import AsnDecodeDoFn, decode_bytes_to_dicts, extract_full_asn_payload_from_binary_mix
from ncc_schema import DETAIL_SCHEMA
from prism_plugin_base import RejectRecord, SourcePlugin
from transform_loader import load_transform

log = logging.getLogger("prism.ncc")

# same file your old pipeline_ncc.py used
FORMAT_XML_PATH = "gs://vf-uk-raid-pre-prod-working/dataflow/formats/format_ncc.xml"

# True  = any undecodable record fails the WHOLE file (retried, then quarantined)
# False = old behaviour (stop at the bad record, keep what was decoded) - only use if your
#         real files legitimately end with filler/garbage bytes
STRICT_DECODE = True

_TYPES = dict(DETAIL_SCHEMA)

# Layout of an NCC file: FILE_HEADER, then (CDR_HEADER + ASN_PAYLOAD) repeated. One place for the numbers, used by the decoder object and by decode().
MIX = dict(
    # File header: its size is stored in the file at byte 4, 4 bytes long
    FileHeaderSizeIsDynamic=True, FileHeaderSizePos=4, FileHeaderSizeLength=4,
    # CDR header in front of each ASN.1 record: fixed 5 bytes
    CDRHeaderSizeIsDynamic=False, CDRHeaderSize=5,
    # ASN.1 payload size: read from the record itself (position / length are only used for indefinite-length records)
    CDRSizeIsDynamic=True, CDRSize=0, CDRSizePos=0, CDRSizeLength=2,
)


# ----------------------------------------------------------------- archive reading
def iter_inner_files(path: str):
    """Yield (inner_file_name, bytes) for every file in `path`.
    Naming matches your old ExtractCompressedFilesToPath:
      zip/tar members -> '<archive_name>__<member>'   single .gz/.bz2/.xz/plain -> name without ext
    """
    low, base = path.lower(), os.path.basename(path)

    def raw() -> bytes:
        with FileSystems.open(path, compression_type=CompressionTypes.UNCOMPRESSED) as f:
            return f.read()

    if low.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(raw())) as zf:
            for m in zf.infolist():
                if not m.is_dir():
                    yield f"{base}__{os.path.basename(m.filename)}", zf.read(m)
    elif low.endswith((".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tar.xz")):
        with tarfile.open(fileobj=io.BytesIO(raw()), mode="r:*") as tf:
            for m in tf:
                if m.isfile():
                    f = tf.extractfile(m)
                    if f is not None:
                        yield f"{base}__{os.path.basename(m.name)}", f.read()
    elif low.endswith(".gz"):
        yield base[:-3], gzip.decompress(raw())
    elif low.endswith(".bz2"):
        yield base[:-4], bz2.decompress(raw())
    elif low.endswith(".xz"):
        yield base[:-3], lzma.decompress(raw())
    else:
        yield base, raw()


# ----------------------------------------------------------------- typing
def _coerce(name: str, value, typ: str):
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return None
    if typ == "STRING":
        return str(value)
    if typ == "INT64":
        return int(value.strip()) if isinstance(value, str) else int(value)
    if typ == "FLOAT64":
        return float(value)
    if typ == "DATE":
        s = str(value).strip()
        datetime.strptime(s, "%Y-%m-%d")        # validate: bad date -> record is rejected, load never fails
        return s
    return value


class NccPlugin(SourcePlugin):
    def setup(self):
        # decoder: loads format XML, builds BER decoder, sets the module-level schema ref
        self.asn = AsnDecodeDoFn(format_xml_path=FORMAT_XML_PATH, required_fields=None, ne_name="NCC", AsnHavingBinaryMix=True, **MIX)
        self.asn.setup()
        # transformation + lookups (loaded ONCE per worker, shared by all files of the job). The code is NOT a file in this image: it is the
        # approved version in prism_transform_code that the orchestrator launched the job with (edited and approved in the GUI).
        self.tr = load_transform("NCC", self.transform_version, self.transform_sha)

    def decode(self, path):
        for inner_name, data in iter_inner_files(path):
            log.info("decoding %s (%d bytes)", inner_name, len(data))
            try:                                     # strip the file header and every CDR header: what is left is the ASN.1 records only
                payload = extract_full_asn_payload_from_binary_mix(data, byteorder=self.asn.byteorder, **MIX)
            except ValueError as e:                  # header sizes do not fit the file: the whole file fails (retried, then quarantined)
                raise ValueError(f"{inner_name}: not a valid NCC file layout: {e}")
            yield from decode_bytes_to_dicts(
                self.asn.decoder, payload, required_fields=None,
                add_filename=inner_name, strict=STRICT_DECODE)

    def transform(self, rec):
        rows = []
        for out in self.tr.process(rec):             # your transform yields several rows per CDR
            out = dict(out)                          # copy at yield time (it mutates one dict)
            try:
                rows.append({c: _coerce(c, out.get(c), t) for c, t in DETAIL_SCHEMA
                             if c not in ("file_id", "loaded_at")})
            except (ValueError, TypeError) as e:
                raise RejectRecord(f"bad value: {e}")
        return rows


Plugin = NccPlugin        # loaded by dataflow_pipeline.py via importlib
