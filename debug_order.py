"""
Debug: generate signed order from Python, show all fields + hash,
so we can compare with Rust.
"""
import os, sys, json, requests
os.chdir(os.path.dirname(os.path.abspath(__file__)))
from dotenv import load_dotenv
load_dotenv()

PRIVATE_KEY = os.getenv("PRIVATE_KEY")
FUNDER = os.getenv("FUNDER")
POLY_API_KEY = os.getenv("POLY_API_KEY")

from py_clob_client.client import ClobClient
from py_clob_client.clob_types import ApiCreds, MarketOrderArgs, OrderType
from py_clob_client.utilities import order_to_json
from py_clob_client.order_builder.builder import OrderBuilder
from py_clob_client.signer import Signer
from py_clob_client.config import get_contract_config

from py_order_utils.model import EOA, POLY_PROXY, OrderData
from py_order_utils.builders import OrderBuilder as UtilsOrderBuilder
from py_order_utils.signer import Signer as UtilsSigner

signer = Signer(PRIVATE_KEY, 137)
eoa = signer.address()
print(f"EOA: {eoa}")
print(f"FUNDER: {FUNDER}")

# Known test values for reproducible comparison
token_id = "38318801337966125369637226170036627239648321417869246404889991476853775338014"
test_salt = 12345678
maker_amount = 2000000   # $2.00 USDC in MWEI
taker_amount = 2352900   # 2.3529 shares in MWEI

print(f"\n--- Test order fields ---")
print(f"  token_id: {token_id}")
print(f"  salt: {test_salt}")
print(f"  maker (FUNDER): {FUNDER}")
print(f"  signer (EOA): {eoa}")
print(f"  makerAmount: {maker_amount}")
print(f"  takerAmount: {taker_amount}")
print(f"  side: BUY (0)")
print(f"  signatureType: POLY_PROXY (1)")
print(f"  feeRateBps: 0")
print(f"  nonce: 0")
print(f"  expiration: 0")

# Build Order struct exactly as py_order_utils does
from py_order_utils.model.order import Order
from py_order_utils.utils import normalize_address, prepend_zx
from Crypto.Hash import keccak as pycryptodome_keccak

# Create Order
order = Order(
    salt=test_salt,
    maker=normalize_address(FUNDER),
    signer=normalize_address(eoa),
    taker=normalize_address("0x0000000000000000000000000000000000000000"),
    tokenId=int(token_id),
    makerAmount=maker_amount,
    takerAmount=taker_amount,
    expiration=0,
    nonce=0,
    feeRateBps=0,
    side=0,  # BUY
    signatureType=1,  # POLY_PROXY
)

print(f"\n--- Normalized addresses ---")
print(f"  maker: {normalize_address(FUNDER)}")
print(f"  signer: {normalize_address(eoa)}")

# Get the contract config
config = get_contract_config(137, False)  # neg_risk=False
exchange = config.exchange
print(f"  exchange: {exchange}")

# Build domain separator
from poly_eip712_structs import make_domain
domain = make_domain(
    name="Polymarket CTF Exchange",
    version="1",
    chainId=str(137),
    verifyingContract=exchange,
)

# Get the signable bytes (EIP-712 preimage: \x19\x01 + domain + struct)
signable = order.signable_bytes(domain=domain)
print(f"\n--- EIP-712 ---")
print(f"  signable_bytes length: {len(signable)}")
print(f"  signable_bytes hex: {signable.hex()}")

# Domain separator (first 32 bytes after \x19\x01 prefix)
print(f"  prefix: {signable[:2].hex()}")
print(f"  domain_sep: {signable[2:34].hex()}")
print(f"  struct_hash: {signable[34:66].hex()}")

# Final hash
import hashlib
def keccak256(data):
    k = pycryptodome_keccak.new(digest_bits=256)
    k.update(data)
    return k.digest()

final_hash = keccak256(signable)
print(f"  final_hash: {final_hash.hex()}")

# Sign it
utils_signer = UtilsSigner(key=PRIVATE_KEY)
from eth_account import Account
sig_obj = Account._sign_hash(prepend_zx(final_hash.hex()), PRIVATE_KEY)
sig_hex = sig_obj.signature.hex()
print(f"  signature: 0x{sig_hex}")
print(f"  sig v: {sig_obj.v}")

# Now show the dict that would be POSTed
d = order.dict()
d["signature"] = prepend_zx(sig_hex)
d["side"] = "BUY"
d["expiration"] = str(d["expiration"])
d["nonce"] = str(d["nonce"])
d["feeRateBps"] = str(d["feeRateBps"])
d["makerAmount"] = str(d["makerAmount"])
d["takerAmount"] = str(d["takerAmount"])
d["tokenId"] = str(d["tokenId"])

print(f"\n--- Final order dict ---")
print(json.dumps(d, indent=2))

print(f"\n--- Field types in final dict ---")
for k, v in d.items():
    print(f"  {k}: {type(v).__name__}")
