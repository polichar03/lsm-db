use lsm_db::Db;

#[test]
fn put_get_delete_works() {
    let mut db = Db::new("wal_test1.log").unwrap();

    db.put(b"apple".to_vec(), b"10".to_vec()).unwrap();
    assert_eq!(db.get(b"apple"), Some(b"10".to_vec()));

    db.delete(b"apple".to_vec()).unwrap();
    assert_eq!(db.get(b"apple"), None);
}

#[test]
fn sorted_iteration_works() {
    let mut db = Db::new("wal_test2.log").unwrap();

    db.put(b"banana".to_vec(), b"2".to_vec()).unwrap();
    db.put(b"apple".to_vec(), b"1".to_vec()).unwrap();
    db.put(b"orange".to_vec(), b"3".to_vec()).unwrap();

    let keys: Vec<Vec<u8>> = db
        .dump_memtable_sorted()
        .into_iter()
        .map(|(k, _)| k)
        .collect();

    assert_eq!(keys, vec![b"apple".to_vec(), b"banana".to_vec(), b"orange".to_vec()]);
}