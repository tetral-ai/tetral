use observe::{InvalidLevel, Level};

#[test]
fn the_level_comes_from_tetral_log_level() {
    let cases: [(Option<&str>, Result<Level, InvalidLevel>); 4] = [
        (None, Ok(Level::Info)),
        (Some(""), Err(InvalidLevel)),
        (Some("debug"), Ok(Level::Debug)),
        (Some("verbose"), Err(InvalidLevel)),
    ];
    for (value, level) in cases {
        unsafe {
            match value {
                Some(value) => std::env::set_var("TETRAL_LOG_LEVEL", value),
                None => std::env::remove_var("TETRAL_LOG_LEVEL"),
            }
        }
        assert_eq!(Level::from_env(), level, "TETRAL_LOG_LEVEL={value:?}");
    }
}
