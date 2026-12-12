
#[test]
fn recover_after_request_handle_error() {
    let mut client = Client::default();
    let headers = RequestHeaders { accept:"text/html", cookie:None, referer:None, content_type:None, requested_with:false };
    for _ in 0..3 {
        let result=client.request(None,super::OPINET_HOST,"/local-error-fixture",headers);
        assert!(result.is_err_and(|e|e.to_string()=="intentional local test failure"));
        assert!(client.session_cache.is_none());
    }
    for _ in 0..2 {
        let page=client.request(None,super::OPINET_HOST,"/local-success-fixture",headers).unwrap();
        assert_eq!(page.status,200);
        assert!(client.session_cache.is_some());
    }
    assert!(client.request(None,super::OPINET_HOST,"/local-error-fixture",headers).is_err());
    assert!(client.session_cache.is_none());
}

#[test]
fn online_after_request_error() {
    let mut client = Client::default();
    let headers = RequestHeaders { accept:"text/html", cookie:None, referer:None, content_type:None, requested_with:false };
    for _ in 0..3 {
        let result=client.request(None,super::OPINET_HOST,"/local-error-fixture",headers);
        assert!(result.is_err_and(|e|e.to_string()=="intentional local test failure"));
        assert!(client.session_cache.is_none());
    }
    let page=client.request(None,super::OPINET_HOST,super::OPDOWN_PATH,headers)
        .expect("HTTPS recovery failed");
    assert_eq!(page.status,200);
    assert!(!page.body.is_empty());
    assert!(client.session_cache.is_some());
}
