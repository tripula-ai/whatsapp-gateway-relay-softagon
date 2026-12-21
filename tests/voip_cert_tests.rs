// The call media's DTLS certificate uses rcgen's default key, and rtc-dtls only accepts Ed25519, P-256 or RSA.
#[test]
fn rcgen_default_key_is_one_the_call_media_accepts() {
    let key = rcgen::KeyPair::generate().expect("generate key");
    assert!(
        key.is_compatible(&rcgen::PKCS_ECDSA_P256_SHA256)
            || key.is_compatible(&rcgen::PKCS_ED25519)
            || key.is_compatible(&rcgen::PKCS_RSA_SHA256),
        "rcgen's default key changed; voice calls would fail with 'Unsupported key_pair'"
    );
}
