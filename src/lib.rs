#![doc = include_str!("../README.md")]

#![cfg_attr(docsrs, feature(doc_cfg))]

mod web_socket_actor;

pub use web_socket_actor::*;

mod web_socket_actor_messages;

pub use web_socket_actor_messages::*;

mod web_socket_reader_actor;

pub use web_socket_reader_actor::*;

#[cfg(test)]
mod web_socket_actor_tests;


/*
pub fn add(left: u64, right: u64) -> u64 {
    left + right
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_works() {
        let result = add(2, 2);
        assert_eq!(result, 4);
    }
}
*/
