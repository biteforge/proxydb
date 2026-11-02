// Who a client certificate says the caller is (docs/plan/postgres.md §8a):
// the identity PROXYDB_ADMIN_CLIENTS is checked against.

#[test]
fn a_certificate_names_its_caller_by_uri_san() {
    let mut params = rcgen::CertificateParams::new(vec!["works-admin.local".to_string()]).unwrap();
    params.subject_alt_names.push(rcgen::SanType::URI("spiffe://worksh.io/works-admin".try_into().unwrap()));
    let cert = params.self_signed(&rcgen::KeyPair::generate().unwrap()).unwrap();
    assert_eq!(proxydb::caller_identity(cert.der()), Some("spiffe://worksh.io/works-admin".to_string()));
}

#[test]
fn a_certificate_without_a_uri_san_names_nobody() {
    let params = rcgen::CertificateParams::new(vec!["works-server.local".to_string()]).unwrap();
    let cert = params.self_signed(&rcgen::KeyPair::generate().unwrap()).unwrap();
    assert_eq!(proxydb::caller_identity(cert.der()), None);
    assert_eq!(proxydb::caller_identity(b"not a certificate"), None);
}
