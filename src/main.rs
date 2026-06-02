use matchmaker_5v5::matchmaker::Matchmaker;
use matchmaker_5v5::player::Player;

#[tokio::main]
async fn main() {
    let mm = Matchmaker::new();

    // Quick smoke test — enqueue a handful of players.
    for id in 1..=10 {
        mm.enqueue(Player::new(id, 1000 + (id as i32 * 50)));
    }

    println!(
        "Matchmaker ready — {} players in pool, {} matches formed.",
        mm.pool_size(),
        mm.matches_formed()
    );
}
