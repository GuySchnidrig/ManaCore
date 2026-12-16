import os
import gzip
import json
import pandas as pd
from datetime import datetime
import ast

from manacore.cardbase.card_names import display_name
from manacore.loader.processed_reader import load_match_data


def load_standings_data(base_path: str) -> pd.DataFrame:
    standings_file = os.path.join(base_path, "standings.csv")
    if not os.path.exists(standings_file):
        raise FileNotFoundError(f"'standings.csv' not found in {base_path}")
    return pd.read_csv(standings_file)


def load_drafted_decks(base_path: str) -> pd.DataFrame:
    decks_file = os.path.join(base_path, "drafted_decks.csv")
    if not os.path.exists(decks_file):
        raise FileNotFoundError(f"'drafted_decks.csv' not found in {base_path}")
    df = pd.read_csv(decks_file)
    return df


def load_card_names(base_path: str) -> dict:
    cards_file = os.path.join(base_path, "scryfall_filtered_cards.json.gz")
    if not os.path.exists(cards_file):
        raise FileNotFoundError(f"'scryfall_filtered_cards.json.gz' not found in {base_path}")
    with gzip.open(cards_file, "rt", encoding="utf-8") as f:
        cards = json.load(f)
    return {card['id']: display_name(card) for card in cards}


def load_cube_history(base_path: str) -> pd.DataFrame:
    cube_history_file = os.path.join(base_path, "cube_history.csv")
    if not os.path.exists(cube_history_file):
        raise FileNotFoundError(f"'cube_history.csv' not found in {base_path}")
    df = pd.read_csv(cube_history_file)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df

def load_mainboard(base_path: str) -> pd.DataFrame:
    load_mainboard_file = os.path.join(base_path, "cube_mainboard.csv")
    if not os.path.exists(load_mainboard_file):
        raise FileNotFoundError(f"'cube_mainboard.csv' not found in {base_path}")
    df = pd.read_csv(load_mainboard_file)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df


def load_drafts_with_timestamp(base_path: str) -> pd.DataFrame:
    drafts_file = os.path.join(base_path, "drafts.csv")
    if not os.path.exists(drafts_file):
        raise FileNotFoundError(f"'drafts.csv' not found in {base_path}")
    df = pd.read_csv(drafts_file)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df


def build_card_availability_map(drafts_df,mainboard_df, cube_history_df):
    availability_map = {}

    # Group mainboard and history by season
    for season in mainboard_df['season_id'].unique():
        # Start with cards from mainboard snapshot
        mainboard_cards = mainboard_df[mainboard_df['season_id'] == season]
        cards_from_mainboard = set(mainboard_cards['scryfallId'])

        # Add any card that appeared in cube history for this season
        season_changes = cube_history_df[cube_history_df['season_id'] == season]
        cards_from_changes = set(season_changes['scryfallId'])

        # Union of both sources
        all_cards = cards_from_mainboard.union(cards_from_changes)

        availability_map[season] = all_cards

    return availability_map

def calculate_card_mainboard_rate_per_season(decks_df: pd.DataFrame, drafts_df: pd.DataFrame, card_availability_map: dict) -> pd.DataFrame:
    # Count how many drafts each card appeared in
    card_drafts = decks_df.groupby(['season_id', 'draft_id', 'scryfallId']).size().reset_index().drop(0, axis=1)
    drafts_per_season = drafts_df.groupby('season_id')['draft_id'].nunique().reset_index()
    drafts_per_season.rename(columns={'draft_id': 'total_drafts_in_season'}, inplace=True)
    # Count drafts with card
    drafts_with_card = card_drafts.groupby(['season_id', 'scryfallId'])['draft_id'].nunique().reset_index()
    drafts_with_card.rename(columns={'draft_id': 'drafts_with_card'}, inplace=True)
    # Prepare result rows
    results = []
    for season, total_row in drafts_per_season.iterrows():
        season_id = total_row['season_id']
        total_drafts = total_row['total_drafts_in_season']
        # All cards available in this season
        all_cards = card_availability_map.get(season_id, set())
        # Filter drafts_with_card for this season
        season_cards = drafts_with_card[drafts_with_card['season_id'] == season_id].set_index('scryfallId')
        for card in all_cards:
            drafts_count = 0
            if card in season_cards.index:
                drafts_count = season_cards.loc[card, 'drafts_with_card']
            mainboard_rate = drafts_count / total_drafts if total_drafts > 0 else 0
            results.append({
                'season_id': season_id,
                'scryfallId': card,
                'drafts_with_card': drafts_count,
                'total_drafts_in_season': total_drafts,
                'mainboard_rate': mainboard_rate
            })
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Get valid seasons from drafts_df
    valid_seasons = set(drafts_df['season_id'].unique())
    
    # Get all unique cards across all valid seasons
    all_cards = set()
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            all_cards.update(cards)
    
    # Total drafts across all seasons
    total_drafts_all = drafts_df['draft_id'].nunique()
    
    # Count drafts with each card across all seasons
    card_drafts_all = decks_df.groupby(['draft_id', 'scryfallId']).size().reset_index().drop(0, axis=1)
    drafts_with_card_all = card_drafts_all.groupby('scryfallId')['draft_id'].nunique().reset_index()
    drafts_with_card_all.rename(columns={'draft_id': 'drafts_with_card'}, inplace=True)
    drafts_with_card_all_indexed = drafts_with_card_all.set_index('scryfallId')
    
    # Create Season-All rows
    for card in all_cards:
        drafts_count = 0
        if card in drafts_with_card_all_indexed.index:
            drafts_count = drafts_with_card_all_indexed.loc[card, 'drafts_with_card']
        mainboard_rate = drafts_count / total_drafts_all if total_drafts_all > 0 else 0
        results.append({
            'season_id': 'Season-All',
            'scryfallId': card,
            'drafts_with_card': drafts_count,
            'total_drafts_in_season': total_drafts_all,
            'mainboard_rate': mainboard_rate
        })
    
    df = pd.DataFrame(results)
    return df[['season_id', 'scryfallId', 'drafts_with_card', 'total_drafts_in_season', 'mainboard_rate']]


def calculate_card_match_winrate_per_season(matches_df, decks_df, card_availability_map, drafts_df):
    # Deduplicate decks
    card_drafts = decks_df[['season_id', 'draft_id', 'player', 'scryfallId']].drop_duplicates(
        subset=['season_id', 'draft_id', 'player', 'scryfallId']
    )
    valid_seasons = set(drafts_df['season_id'].unique())
    availability_rows = []
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            for card in cards:
                availability_rows.append({'season_id': season, 'scryfallId': card})
    availability_df = pd.DataFrame(availability_rows)
    valid_card_drafts = card_drafts.merge(
        availability_df,
        on=['season_id', 'scryfallId'],
        how='inner'
    )
    merged_p1 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player1'}),
        on=['season_id', 'draft_id', 'player1'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p1'})
    merged_p2 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player2'}),
        on=['season_id', 'draft_id', 'player2'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p2'})
    # Include match_id for uniqueness
    p1_long = merged_p1[['season_id', 'match_id', 'card_p1', 'player1Wins', 'player2Wins']].rename(columns={'card_p1': 'scryfallId'})
    p2_long = merged_p2[['season_id', 'match_id', 'card_p2', 'player2Wins', 'player1Wins']].rename(columns={'card_p2': 'scryfallId'})
    p1_long = p1_long.dropna(subset=['scryfallId'])
    p2_long = p2_long.dropna(subset=['scryfallId'])
    p1_long['matches_played'] = 1
    p1_long['matches_won'] = (p1_long['player1Wins'] > p1_long['player2Wins']).astype(int)
    p2_long['matches_played'] = 1
    p2_long['matches_won'] = (p2_long['player2Wins'] > p2_long['player1Wins']).astype(int)
    all_players = pd.concat([p1_long, p2_long], ignore_index=True)
    # Drop duplicates on season_id, match_id, card to avoid double counting
    all_players = all_players.drop_duplicates(subset=['season_id', 'match_id', 'scryfallId'])
    aggregated = all_players.groupby(['season_id', 'scryfallId']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    full_df = availability_df.merge(
        aggregated,
        on=['season_id', 'scryfallId'],
        how='left'
    ).fillna({'matches_played': 0, 'matches_won': 0})
    full_df['match_win_rate'] = full_df.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Get all unique cards across all valid seasons
    all_cards = set()
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            all_cards.update(cards)
    
    # Aggregate across all seasons for each card
    all_seasons_agg = all_players.groupby('scryfallId').agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    # Create Season-All availability (all cards)
    all_seasons_avail = pd.DataFrame({
        'season_id': 'Season-All',
        'scryfallId': list(all_cards)
    })
    
    # Merge and calculate winrate
    all_seasons_df = all_seasons_avail.merge(
        all_seasons_agg,
        on='scryfallId',
        how='left'
    ).fillna({'matches_played': 0, 'matches_won': 0})
    
    all_seasons_df['match_win_rate'] = all_seasons_df.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    
    # Combine with per-season results
    full_df = pd.concat([full_df, all_seasons_df], ignore_index=True)
    
    return full_df

def calculate_card_game_winrate_per_season(matches_df, decks_df, card_availability_map, drafts_df):
    # Deduplicate decks to unique cards per player per draft per season
    card_drafts = decks_df[['season_id', 'draft_id', 'player', 'scryfallId']].drop_duplicates()
    
    # Get only seasons present in drafts_df
    valid_seasons = set(drafts_df['season_id'].unique())
    
    # Create availability DataFrame from card_availability_map but only for valid seasons
    availability_rows = []
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            for card in cards:
                availability_rows.append({'season_id': season, 'scryfallId': card})
    availability_df = pd.DataFrame(availability_rows)
    
    # Filter card drafts by availability and deduplicate again
    valid_card_drafts = card_drafts.merge(
        availability_df,
        on=['season_id', 'scryfallId'],
        how='inner'
    ).drop_duplicates(subset=['season_id', 'draft_id', 'player', 'scryfallId'])
    
    # Melt matches_df to get player rows: each row corresponds to a player in a match
    p1 = matches_df[['season_id', 'match_id', 'draft_id', 'player1', 'player2', 'player1Wins', 'player2Wins', 'draws']].copy()
    p1 = p1.rename(columns={
        'player1': 'player',
        'player2': 'opponent',
        'player1Wins': 'playerWins',
        'player2Wins': 'opponentWins'
    })
    p1['player_position'] = 'player1'
    
    p2 = matches_df[['season_id', 'match_id', 'draft_id', 'player1', 'player2', 'player1Wins', 'player2Wins', 'draws']].copy()
    p2 = p2.rename(columns={
        'player2': 'player',
        'player1': 'opponent',
        'player2Wins': 'playerWins',
        'player1Wins': 'opponentWins'
    })
    p2['player_position'] = 'player2'
    
    matches_long = pd.concat([p1, p2], ignore_index=True)
    
    # Merge with valid_card_drafts to get cards per player in each match
    merged = matches_long.merge(
        valid_card_drafts,
        on=['season_id', 'draft_id', 'player'],
        how='inner'
    )
    
    # Calculate games played and games won from each player's perspective
    merged['games_played'] = merged['playerWins'] + merged['opponentWins'] #+ merged['draws']
    merged['games_won'] = merged['playerWins']
    
    # Aggregate per season, card to get total games played and won
    aggregated = merged.groupby(['season_id', 'scryfallId']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    
    # Merge with availability to include cards with zero games played
    full_df = availability_df.merge(
        aggregated,
        on=['season_id', 'scryfallId'],
        how='left'
    ).fillna({'games_played': 0, 'games_won': 0})
    
    full_df['game_win_rate'] = full_df.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    
    # ===== ADD "ALL SEASONS" AGGREGATE =====
    # Get all unique cards across all valid seasons
    all_cards = set()
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            all_cards.update(cards)
    
    # Aggregate across all seasons for each card
    all_seasons_agg = merged.groupby('scryfallId').agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    
    # Create all seasons availability (all cards)
    all_seasons_avail = pd.DataFrame({
        'season_id': 'Season-All',
        'scryfallId': list(all_cards)
    })
    
    # Merge and calculate winrate
    all_seasons_df = all_seasons_avail.merge(
        all_seasons_agg,
        on='scryfallId',
        how='left'
    ).fillna({'games_played': 0, 'games_won': 0})
    
    all_seasons_df['game_win_rate'] = all_seasons_df.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    
    # Combine with per-season results
    full_df = pd.concat([full_df, all_seasons_df], ignore_index=True)
    
    return full_df



def calculate_archetype_match_winrate(matches_df: pd.DataFrame, decks_df: pd.DataFrame) -> pd.DataFrame:
    # First get unique archetypes per player per draft + season to avoid duplicates
    player_archetypes = decks_df[['season_id', 'draft_id', 'player', 'archetype']].drop_duplicates()
    # Merge archetype info for player1 and player2 in matches
    merged = matches_df.merge(
        player_archetypes.rename(columns={'player': 'player1', 'archetype': 'archetype_p1'}),
        on=['season_id', 'draft_id', 'player1'], how='left'
    ).merge(
        player_archetypes.rename(columns={'player': 'player2', 'archetype': 'archetype_p2'}),
        on=['season_id', 'draft_id', 'player2'], how='left'
    )
    # Create long format: one row per player per match with their archetype, wins, and whether they won
    p1 = merged[['season_id', 'archetype_p1', 'player1Wins', 'player2Wins']].rename(
        columns={'archetype_p1': 'archetype', 'player1Wins': 'wins', 'player2Wins': 'losses'})
    p2 = merged[['season_id', 'archetype_p2', 'player2Wins', 'player1Wins']].rename(
        columns={'archetype_p2': 'archetype', 'player2Wins': 'wins', 'player1Wins': 'losses'})
    combined = pd.concat([p1, p2], ignore_index=True).dropna(subset=['archetype'])
    combined['matches_played'] = 1
    combined['matches_won'] = (combined['wins'] > combined['losses']).astype(int)
    # Aggregate by season and archetype
    result = combined.groupby(['season_id', 'archetype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    result['match_win_rate'] = result['matches_won'] / result['matches_played']
    result = result[['season_id', 'archetype', 'matches_won', 'matches_played', 'match_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each archetype
    all_seasons_agg = combined.groupby('archetype').agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    all_seasons_agg['season_id'] = 'Season-All'
    all_seasons_agg['match_win_rate'] = all_seasons_agg['matches_won'] / all_seasons_agg['matches_played']
    all_seasons_agg = all_seasons_agg[['season_id', 'archetype', 'matches_won', 'matches_played', 'match_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_agg], ignore_index=True)
    
    return result

def calculate_archetype_game_winrate(matches_df: pd.DataFrame, decks_df: pd.DataFrame) -> pd.DataFrame:
    # First get unique archetypes per player per draft + season to avoid duplicates
    player_archetypes = decks_df[['season_id', 'draft_id', 'player', 'archetype']].drop_duplicates()
   
    # Merge archetype info for player1 and player2 in matches
    merged = matches_df.merge(
        player_archetypes.rename(columns={'player': 'player1', 'archetype': 'archetype_p1'}),
        on=['season_id', 'draft_id', 'player1'], how='left'
    ).merge(
        player_archetypes.rename(columns={'player': 'player2', 'archetype': 'archetype_p2'}),
        on=['season_id', 'draft_id', 'player2'], how='left'
    )
   
    # FIXED: Include draws in total games calculation
    merged['total_games_per_match'] = merged['player1Wins'] + merged['player2Wins'] #+ merged['draws'].fillna(0)
   
    # Create long format: one row per player per match with their archetype and game counts
    p1 = merged[['season_id', 'archetype_p1', 'player1Wins', 'total_games_per_match']].rename(
        columns={'archetype_p1': 'archetype', 'player1Wins': 'games_won'})
    p2 = merged[['season_id', 'archetype_p2', 'player2Wins', 'total_games_per_match']].rename(
        columns={'archetype_p2': 'archetype', 'player2Wins': 'games_won'})
   
    combined = pd.concat([p1, p2], ignore_index=True).dropna(subset=['archetype'])
   
    # Aggregate by season and archetype
    result = combined.groupby(['season_id', 'archetype']).agg(
        games_played=('total_games_per_match', 'sum'),  
        games_won=('games_won', 'sum')                  
    ).reset_index()
    result['game_win_rate'] = result['games_won'] / result['games_played']
    result = result[['season_id', 'archetype', 'games_won', 'games_played', 'game_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each archetype
    all_seasons_agg = combined.groupby('archetype').agg(
        games_played=('total_games_per_match', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    
    all_seasons_agg['season_id'] = 'Season-All'
    all_seasons_agg['game_win_rate'] = all_seasons_agg['games_won'] / all_seasons_agg['games_played']
    all_seasons_agg = all_seasons_agg[['season_id', 'archetype', 'games_won', 'games_played', 'game_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_agg], ignore_index=True)
    
    return result

def calculate_most_picked_card_by_player(decks_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate the most picked card by each player.

    Args:
        decks_df: DataFrame with drafted decks data, must contain columns ['player', 'scryfallId']

    Returns:
        DataFrame with columns ['player', 'scryfallId', 'pick_count'] containing each player's most picked card and how many times they picked it.
    """
    # Count number of times each player picked each card
    picks = decks_df.groupby(['player', 'scryfallId']).size().reset_index(name='pick_count')

    # For each player, find the card with the max pick_count
    idx = picks.groupby('player')['pick_count'].idxmax()

    most_picked = picks.loc[idx].reset_index(drop=True)

    return most_picked


POWER_PIECES = [
    'Black Lotus',
    'Gleemox',
    'Mana Crypt',
    'Time Walk',
    'Ancestral Recall',
    'Sol Ring',
    'Mox Poison',
    'Mox Sapphire',
    'Mox Pearl',
    'Mox Jet',
    'Mox Ruby',
    'Mox Emerald',
]


def calculate_power_pieces_by_player(decks_df: pd.DataFrame, card_names: dict) -> pd.DataFrame:
    """
    Count the power pieces each player has drafted, per season and across all seasons.

    Args:
        decks_df: DataFrame with drafted decks data, must contain columns
                  ['season_id', 'draft_id', 'player', 'scryfallId']
        card_names: Dictionary mapping scryfallId to card name

    Returns:
        DataFrame with columns ['season_id', 'player', 'drafts_played', 'seasons_played',
        'power_count', 'avg_power_per_draft', 'avg_power_per_season', 'most_picked_power_card',
        'most_picked_power_count']. Rows with season_id 'Season-All' aggregate over all seasons.
    """
    # card_name and player_id are only added to drafted_decks.csv by improve_csv.py, which runs after
    # the stats, so look the names up here and leave player_id to improve_csv.py
    decks_df = decks_df.copy()
    decks_df['card_name'] = decks_df['scryfallId'].map(card_names)

    power = decks_df[decks_df['card_name'].isin(POWER_PIECES)]

    # Every player who played a draft, so players without power show up with 0
    played = decks_df[['season_id', 'draft_id', 'player']].drop_duplicates()

    def summarize(group_cols, played_df, power_df):
        stats = played_df.groupby(group_cols).agg(
            drafts_played=('draft_id', 'nunique'),
            seasons_played=('season_id', 'nunique')
        ).reset_index()

        counts = power_df.groupby(group_cols).size().reset_index(name='power_count')
        stats = stats.merge(counts, on=group_cols, how='left')
        stats['power_count'] = stats['power_count'].fillna(0).astype(int)
        stats['avg_power_per_draft'] = stats['power_count'] / stats['drafts_played']
        stats['avg_power_per_season'] = stats['power_count'] / stats['seasons_played']

        # Most picked power card (ties broken alphabetically)
        card_counts = power_df.groupby(group_cols + ['card_name']).size().reset_index(name='most_picked_power_count')
        card_counts = card_counts.sort_values(group_cols + ['most_picked_power_count', 'card_name'],
                                              ascending=[True] * len(group_cols) + [False, True])
        top = card_counts.drop_duplicates(subset=group_cols).rename(columns={'card_name': 'most_picked_power_card'})
        stats = stats.merge(top, on=group_cols, how='left')
        stats['most_picked_power_count'] = stats['most_picked_power_count'].fillna(0).astype(int)
        return stats

    per_season = summarize(['season_id', 'player'], played, power)

    all_seasons = summarize(['player'], played, power)
    all_seasons['season_id'] = 'Season-All'

    result = pd.concat([per_season, all_seasons], ignore_index=True)
    result = result[['season_id', 'player', 'drafts_played', 'seasons_played', 'power_count',
                     'avg_power_per_draft', 'avg_power_per_season', 'most_picked_power_card',
                     'most_picked_power_count']]
    return result.sort_values(['season_id', 'player']).reset_index(drop=True)


def calculate_season_ranking(standings_df: pd.DataFrame) -> pd.DataFrame:
    """
    Rank players of the newest season by average match points per draft.

    Args:
        standings_df: DataFrame with standings data, must contain columns
                      ['season_id', 'draft_id', 'player', 'match_points', 'OMP', 'GWP', 'OGP']

    Returns:
        DataFrame with columns ['season_id', 'rank', 'player', 'drafts_played', 'total_points',
        'avg_points_per_draft', 'OMP', 'GWP', 'OGP']. Tiebreakers are the player's OMP, GWP and OGP
        averaged over the season's drafts; only players equal on all of them share a rank.
    """
    # Newest season = season of the latest draft (season names don't sort reliably, e.g. Season-10)
    latest_season = standings_df.loc[standings_df['draft_id'].idxmax(), 'season_id']
    season = standings_df[standings_df['season_id'] == latest_season]

    ranking = season.groupby('player').agg(
        drafts_played=('draft_id', 'nunique'),
        total_points=('match_points', 'sum'),
        OMP=('OMP', 'mean'),
        GWP=('GWP', 'mean'),
        OGP=('OGP', 'mean')
    ).reset_index()
    ranking['avg_points_per_draft'] = (ranking['total_points'] / ranking['drafts_played']).round(4)
    ranking[['OMP', 'GWP', 'OGP']] = ranking[['OMP', 'GWP', 'OGP']].round(4)

    tiebreak_cols = ['avg_points_per_draft', 'OMP', 'GWP', 'OGP']
    ranking = ranking.sort_values(tiebreak_cols + ['player'], ascending=[False] * len(tiebreak_cols) + [True])
    ranking['tiebreak_tuple'] = list(zip(*(ranking[c] for c in tiebreak_cols)))
    ranking['rank'] = ranking['tiebreak_tuple'].rank(method='min', ascending=False).astype(int)
    ranking['season_id'] = latest_season

    return ranking[['season_id', 'rank', 'player', 'drafts_played', 'total_points',
                    'avg_points_per_draft', 'OMP', 'GWP', 'OGP']].reset_index(drop=True)


def calculate_decktype_match_winrate(matches_df, draftedecks_df, decktype_level='decktype'):
    # Reduce to unique player decktypes per draft
    player_decktypes = draftedecks_df[['season_id', 'draft_id', 'player', decktype_level]].drop_duplicates()
    # Merge decktype info for both players into matches
    merged = matches_df.merge(
        player_decktypes.rename(columns={'player': 'player1', decktype_level: 'decktype_p1'}),
        on=['season_id', 'draft_id', 'player1'], how='left'
    ).merge(
        player_decktypes.rename(columns={'player': 'player2', decktype_level: 'decktype_p2'}),
        on=['season_id', 'draft_id', 'player2'], how='left'
    )
    # Determine winner decktype
    def get_winner_decktype(row):
        if row['player1Wins'] > row['player2Wins']:
            return row['decktype_p1']
        elif row['player2Wins'] > row['player1Wins']:
            return row['decktype_p2']
        else:
            return None
    merged['winner_decktype'] = merged.apply(get_winner_decktype, axis=1)
    # Prepare player-centric data
    p1 = merged[['season_id', 'draft_id', 'decktype_p1', 'player1Wins', 'player2Wins']].rename(columns={'decktype_p1': decktype_level})
    p2 = merged[['season_id', 'draft_id', 'decktype_p2', 'player2Wins', 'player1Wins']].rename(
        columns={'decktype_p2': decktype_level, 'player2Wins': 'player1Wins', 'player1Wins': 'player2Wins'}
    )
    all_players = pd.concat([p1, p2], ignore_index=True).dropna(subset=[decktype_level])
    all_players['won'] = all_players['player1Wins'] > all_players['player2Wins']
    # Group and calculate
    result = all_players.groupby(['season_id', decktype_level]).agg(
        matches_played=('draft_id', 'count'),
        matches_won=('won', 'sum')
    ).reset_index()
    result['match_win_rate'] = result['matches_won'] / result['matches_played']
    result = result[['season_id', decktype_level, 'matches_won', 'matches_played', 'match_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each decktype
    all_seasons_agg = all_players.groupby(decktype_level).agg(
        matches_played=('draft_id', 'count'),
        matches_won=('won', 'sum')
    ).reset_index()
    
    all_seasons_agg['season_id'] = 'Season-All'
    all_seasons_agg['match_win_rate'] = all_seasons_agg['matches_won'] / all_seasons_agg['matches_played']
    all_seasons_agg = all_seasons_agg[['season_id', decktype_level, 'matches_won', 'matches_played', 'match_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_agg], ignore_index=True)
    
    return result


def calculate_decktype_game_winrate(matches_df, decks_df, decktype_column):
    """
    Calculate decktype game winrate as games won / games played.
   
    Parameters:
    - matches_df: DataFrame with ['season_id', 'draft_id', 'player1', 'player2', 'player1Wins', 'player2Wins', 'draws']
    - decks_df: DataFrame with ['season_id', 'draft_id', 'player', decktype_column]
    - decktype_column: str, column name for decktype level (e.g., 'decktype')
   
    Returns:
    - DataFrame with season_id, decktype and their game winrate.
    """
    # First reduce decks_df to unique player-draft decktypes to avoid duplication
    unique_decks = decks_df[['season_id', 'draft_id', 'player', decktype_column]].drop_duplicates()
   
    # Merge decktype info onto player1 and player2 in matches
    merged_p1 = matches_df.merge(
        unique_decks.rename(columns={'player': 'player1', decktype_column: f'{decktype_column}_p1'}),
        on=['season_id', 'draft_id', 'player1'],  # Include season_id in merge
        how='left'
    )
    merged_p2 = matches_df.merge(
        unique_decks.rename(columns={'player': 'player2', decktype_column: f'{decktype_column}_p2'}),
        on=['season_id', 'draft_id', 'player2'],  # Include season_id in merge
        how='left'
    )
   
    if 'draws' not in matches_df.columns:
        merged_p1['draws'] = 0
        merged_p2['draws'] = 0
    else:
        merged_p1['draws'] = merged_p1['draws'].fillna(0)
        merged_p2['draws'] = merged_p2['draws'].fillna(0)
   
    merged_p1['total_games'] = merged_p1['player1Wins'] + merged_p1['player2Wins'] #+ merged_p1['draws']
    merged_p2['total_games'] = merged_p2['player1Wins'] + merged_p2['player2Wins'] #+ merged_p2['draws']
   
    # Aggregate games won and games played by season_id and decktype for player1 decks
    p1_stats = merged_p1.groupby(['season_id', f'{decktype_column}_p1']).agg(
        games_won=('player1Wins', 'sum'),
        games_played=('total_games', 'sum')
    ).reset_index().rename(columns={f'{decktype_column}_p1': decktype_column})
   
    # Aggregate games won and games played by season_id and decktype for player2 decks
    p2_stats = merged_p2.groupby(['season_id', f'{decktype_column}_p2']).agg(
        games_won=('player2Wins', 'sum'),
        games_played=('total_games', 'sum')
    ).reset_index().rename(columns={f'{decktype_column}_p2': decktype_column})
   
    # Combine stats from both players
    combined = pd.merge(p1_stats, p2_stats, on=['season_id', decktype_column], how='outer', suffixes=('_p1', '_p2')).fillna(0)
   
    # Sum wins and games played across both player1 and player2 decks
    combined['games_won'] = combined['games_won_p1'] + combined['games_won_p2']
    combined['games_played'] = combined['games_played_p1'] + combined['games_played_p2']
   
    # Calculate winrate
    combined['game_winrate'] = combined['games_won'] / combined['games_played']
   
    result = combined[['season_id', decktype_column, 'games_won', 'games_played', 'game_winrate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for player1 decks
    p1_all = merged_p1.groupby(f'{decktype_column}_p1').agg(
        games_won=('player1Wins', 'sum'),
        games_played=('total_games', 'sum')
    ).reset_index().rename(columns={f'{decktype_column}_p1': decktype_column})
    
    # Aggregate across all seasons for player2 decks
    p2_all = merged_p2.groupby(f'{decktype_column}_p2').agg(
        games_won=('player2Wins', 'sum'),
        games_played=('total_games', 'sum')
    ).reset_index().rename(columns={f'{decktype_column}_p2': decktype_column})
    
    # Combine stats from both players
    combined_all = pd.merge(p1_all, p2_all, on=decktype_column, how='outer', suffixes=('_p1', '_p2')).fillna(0)
    
    combined_all['games_won'] = combined_all['games_won_p1'] + combined_all['games_won_p2']
    combined_all['games_played'] = combined_all['games_played_p1'] + combined_all['games_played_p2']
    combined_all['season_id'] = 'Season-All'
    combined_all['game_winrate'] = combined_all['games_won'] / combined_all['games_played']
    
    all_seasons_result = combined_all[['season_id', decktype_column, 'games_won', 'games_played', 'game_winrate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result

def calculate_combined_winrates_per_season(matches_df: pd.DataFrame, decks_df: pd.DataFrame) -> pd.DataFrame:
    results = []
    unique_decks = decks_df[['player', 'draft_id', 'scryfallId']].drop_duplicates()
    player_card_pairs = unique_decks[['player', 'scryfallId']].drop_duplicates()
    for _, row in player_card_pairs.iterrows():
        player = row['player']
        card = row['scryfallId']
        # Drafts where player picked this card
        player_drafts = unique_decks[
            (unique_decks['player'] == player) &
            (unique_decks['scryfallId'] == card)
        ]['draft_id'].unique()
        if len(player_drafts) == 0:
            continue
        # Matches in relevant drafts with this player
        relevant_matches = matches_df[
            (matches_df['draft_id'].isin(player_drafts)) &
            ((matches_df['player1'] == player) | (matches_df['player2'] == player))
        ]
        if relevant_matches.empty:
            continue
        for season_id, season_matches in relevant_matches.groupby('season_id'):
            matches_played = len(season_matches)
            player1_is_player = season_matches['player1'] == player
            player1_wins = season_matches['player1Wins']
            player2_wins = season_matches['player2Wins']
            draws = season_matches['draws']
            matches_won = (
                ((player1_is_player) & (player1_wins > player2_wins)) |
                (~player1_is_player & (player2_wins > player1_wins))
            ).sum()
            matches_drawn = (player1_wins == player2_wins).sum()
            matches_lost = matches_played - matches_won - matches_drawn
            games_played = (player1_wins + player2_wins).sum()
            games_won = (
                season_matches.loc[player1_is_player, 'player1Wins'].sum() +
                season_matches.loc[~player1_is_player, 'player2Wins'].sum()
            )
            games_drawn = draws.sum()
            games_lost = games_played - games_won
            match_win_rate = matches_won / matches_played if matches_played else 0.0
            match_draw_rate = matches_drawn / matches_played if matches_played else 0.0
            game_win_rate = games_won / games_played if games_played else 0.0
            game_draw_rate = games_drawn / games_played if games_played else 0.0
            results.append({
                'player': player,
                'scryfallId': card,
                'season_id': season_id,
                'num_drafts_with_card': len(player_drafts),
                'matches_played': matches_played,
                'matches_won': matches_won,
                'matches_drawn': matches_drawn,
                'matches_lost': matches_lost,
                'match_win_rate': match_win_rate,
                'match_draw_rate': match_draw_rate,
                'games_played': games_played,
                'games_won': games_won,
                'games_drawn': games_drawn,
                'games_lost': games_lost,
                'game_win_rate': game_win_rate,
                'game_draw_rate': game_draw_rate,
            })
        
        # ===== ADD "SEASON-ALL" AGGREGATE =====
        # Calculate stats across all seasons for this player-card pair
        matches_played_all = len(relevant_matches)
        player1_is_player_all = relevant_matches['player1'] == player
        player1_wins_all = relevant_matches['player1Wins']
        player2_wins_all = relevant_matches['player2Wins']
        draws_all = relevant_matches['draws']
        
        matches_won_all = (
            ((player1_is_player_all) & (player1_wins_all > player2_wins_all)) |
            (~player1_is_player_all & (player2_wins_all > player1_wins_all))
        ).sum()
        matches_drawn_all = (player1_wins_all == player2_wins_all).sum()
        matches_lost_all = matches_played_all - matches_won_all - matches_drawn_all
        
        games_played_all = (player1_wins_all + player2_wins_all).sum()
        games_won_all = (
            relevant_matches.loc[player1_is_player_all, 'player1Wins'].sum() +
            relevant_matches.loc[~player1_is_player_all, 'player2Wins'].sum()
        )
        games_drawn_all = draws_all.sum()
        games_lost_all = games_played_all - games_won_all
        
        match_win_rate_all = matches_won_all / matches_played_all if matches_played_all else 0.0
        match_draw_rate_all = matches_drawn_all / matches_played_all if matches_played_all else 0.0
        game_win_rate_all = games_won_all / games_played_all if games_played_all else 0.0
        game_draw_rate_all = games_drawn_all / games_played_all if games_played_all else 0.0
        
        results.append({
            'player': player,
            'scryfallId': card,
            'season_id': 'Season-All',
            'num_drafts_with_card': len(player_drafts),
            'matches_played': matches_played_all,
            'matches_won': matches_won_all,
            'matches_drawn': matches_drawn_all,
            'matches_lost': matches_lost_all,
            'match_win_rate': match_win_rate_all,
            'match_draw_rate': match_draw_rate_all,
            'games_played': games_played_all,
            'games_won': games_won_all,
            'games_drawn': games_drawn_all,
            'games_lost': games_lost_all,
            'game_win_rate': game_win_rate_all,
            'game_draw_rate': game_draw_rate_all,
        })
    
    return pd.DataFrame(results)

def calculate_player_archetype_game_winrate(matches_df: pd.DataFrame, decks_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate both match-level and game-level winrates per player per archetype.
    Draws are NOT counted as games played.
    Returns DataFrame with columns:
    ['season_id', 'player', 'archetype', 'matches_played', 'matches_won',
     'match_win_rate', 'games_played', 'games_won', 'game_win_rate']
    """
    player_archetypes = decks_df[['season_id', 'draft_id', 'player', 'archetype']].drop_duplicates()
    # Merge archetypes onto matches for both players
    merged = matches_df.merge(
        player_archetypes.rename(columns={'player': 'player1', 'archetype': 'archetype_p1'}),
        on=['season_id', 'draft_id', 'player1'], how='left'
    ).merge(
        player_archetypes.rename(columns={'player': 'player2', 'archetype': 'archetype_p2'}),
        on=['season_id', 'draft_id', 'player2'], how='left'
    )
    merged['total_games_per_match'] = merged['player1Wins'] + merged['player2Wins']  # Exclude draws
    # Prepare per-player match data (long format)
    p1_match = merged[['season_id', 'player1', 'archetype_p1', 'player1Wins', 'player2Wins', 'draft_id']].rename(
        columns={'player1': 'player', 'archetype_p1': 'archetype'}
    )
    p2_match = merged[['season_id', 'player2', 'archetype_p2', 'player2Wins', 'player1Wins', 'draft_id']].rename(
        columns={'player2': 'player', 'archetype_p2': 'archetype', 'player2Wins': 'player1Wins', 'player1Wins': 'player2Wins'}
    )
    match_long = pd.concat([p1_match, p2_match], ignore_index=True).dropna(subset=['archetype'])
    match_long['match_won'] = match_long['player1Wins'] > match_long['player2Wins']
    match_long['matches_played'] = 1
    # Prepare per-player game data (long format)
    p1_game = merged[['season_id', 'player1', 'archetype_p1', 'player1Wins', 'total_games_per_match']].rename(
        columns={'player1': 'player', 'archetype_p1': 'archetype', 'player1Wins': 'games_won'}
    )
    p2_game = merged[['season_id', 'player2', 'archetype_p2', 'player2Wins', 'total_games_per_match']].rename(
        columns={'player2': 'player', 'archetype_p2': 'archetype', 'player2Wins': 'games_won'}
    )
    game_long = pd.concat([p1_game, p2_game], ignore_index=True).dropna(subset=['archetype'])
    # Aggregate match stats
    match_agg = match_long.groupby(['season_id', 'player', 'archetype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('match_won', 'sum')
    ).reset_index()
    match_agg['match_win_rate'] = match_agg['matches_won'] / match_agg['matches_played']
    # Aggregate game stats
    game_agg = game_long.groupby(['season_id', 'player', 'archetype']).agg(
        games_played=('total_games_per_match', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    game_agg['game_win_rate'] = game_agg['games_won'] / game_agg['games_played']
    # Merge match and game stats
    result = pd.merge(match_agg, game_agg, on=['season_id', 'player', 'archetype'], how='outer')
    result = result[['season_id', 'player', 'archetype', 'games_won', 'games_played', 'game_win_rate',
                     'matches_won', 'matches_played', 'match_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate match stats across all seasons
    match_agg_all = match_long.groupby(['player', 'archetype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('match_won', 'sum')
    ).reset_index()
    match_agg_all['season_id'] = 'Season-All'
    match_agg_all['match_win_rate'] = match_agg_all['matches_won'] / match_agg_all['matches_played']
    
    # Aggregate game stats across all seasons
    game_agg_all = game_long.groupby(['player', 'archetype']).agg(
        games_played=('total_games_per_match', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    game_agg_all['season_id'] = 'Season-All'
    game_agg_all['game_win_rate'] = game_agg_all['games_won'] / game_agg_all['games_played']
    
    # Merge match and game stats for Season-All
    result_all = pd.merge(match_agg_all, game_agg_all, on=['season_id', 'player', 'archetype'], how='outer')
    result_all = result_all[['season_id', 'player', 'archetype', 'games_won', 'games_played', 'game_win_rate',
                             'matches_won', 'matches_played', 'match_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, result_all], ignore_index=True)
    
    return result


def calculate_player_decktype_game_winrate(matches_df: pd.DataFrame, decks_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculate both match-level and game-level winrates per player per decktype.
    Draws are NOT counted as games played.
   
    Returns DataFrame with columns:
    ['season_id', 'player', 'decktype', 'matches_played', 'matches_won',
     'match_win_rate', 'games_played', 'games_won', 'game_win_rate']
    """
    player_decktypes = decks_df[['season_id', 'draft_id', 'player', 'decktype']].drop_duplicates()
    merged = matches_df.merge(
        player_decktypes.rename(columns={'player': 'player1', 'decktype': 'decktype_p1'}),
        on=['season_id', 'draft_id', 'player1'], how='left'
    ).merge(
        player_decktypes.rename(columns={'player': 'player2', 'decktype': 'decktype_p2'}),
        on=['season_id', 'draft_id', 'player2'], how='left'
    )
    merged['total_games_per_match'] = merged['player1Wins'] + merged['player2Wins']  # Exclude draws
    p1_match = merged[['season_id', 'player1', 'decktype_p1', 'player1Wins', 'player2Wins', 'draft_id']].rename(
        columns={'player1': 'player', 'decktype_p1': 'decktype'}
    )
    p2_match = merged[['season_id', 'player2', 'decktype_p2', 'player2Wins', 'player1Wins', 'draft_id']].rename(
        columns={'player2': 'player', 'decktype_p2': 'decktype', 'player2Wins': 'player1Wins', 'player1Wins': 'player2Wins'}
    )
    match_long = pd.concat([p1_match, p2_match], ignore_index=True).dropna(subset=['decktype'])
    match_long['match_won'] = match_long['player1Wins'] > match_long['player2Wins']
    match_long['matches_played'] = 1
    p1_game = merged[['season_id', 'player1', 'decktype_p1', 'player1Wins', 'total_games_per_match']].rename(
        columns={'player1': 'player', 'decktype_p1': 'decktype', 'player1Wins': 'games_won'}
    )
    p2_game = merged[['season_id', 'player2', 'decktype_p2', 'player2Wins', 'total_games_per_match']].rename(
        columns={'player2': 'player', 'decktype_p2': 'decktype', 'player2Wins': 'games_won'}
    )
    game_long = pd.concat([p1_game, p2_game], ignore_index=True).dropna(subset=['decktype'])
    match_agg = match_long.groupby(['season_id', 'player', 'decktype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('match_won', 'sum')
    ).reset_index()
    match_agg['match_win_rate'] = match_agg['matches_won'] / match_agg['matches_played']
    game_agg = game_long.groupby(['season_id', 'player', 'decktype']).agg(
        games_played=('total_games_per_match', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    game_agg['game_win_rate'] = game_agg['games_won'] / game_agg['games_played']
    result = pd.merge(match_agg, game_agg, on=['season_id', 'player', 'decktype'], how='outer')
    result = result[['season_id', 'player', 'decktype', 'games_won', 'games_played',  'game_win_rate',
                     'matches_won', 'matches_played', 'match_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate match stats across all seasons
    match_agg_all = match_long.groupby(['player', 'decktype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('match_won', 'sum')
    ).reset_index()
    match_agg_all['season_id'] = 'Season-All'
    match_agg_all['match_win_rate'] = match_agg_all['matches_won'] / match_agg_all['matches_played']
    
    # Aggregate game stats across all seasons
    game_agg_all = game_long.groupby(['player', 'decktype']).agg(
        games_played=('total_games_per_match', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    game_agg_all['season_id'] = 'Season-All'
    game_agg_all['game_win_rate'] = game_agg_all['games_won'] / game_agg_all['games_played']
    
    # Merge match and game stats for Season-All
    result_all = pd.merge(match_agg_all, game_agg_all, on=['season_id', 'player', 'decktype'], how='outer')
    result_all = result_all[['season_id', 'player', 'decktype', 'games_won', 'games_played',  'game_win_rate',
                             'matches_won', 'matches_played', 'match_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, result_all], ignore_index=True)
    
    return result


def calculate_player_game_and_match_stats(matches_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates overall game and match winrates for each player.
    Draws are NOT counted as games played.
    Returns:
        DataFrame with columns:
        ['season_id', 'player', 'games_played', 'games_won', 'games_drawn', 'game_win_rate',
         'matches_played', 'matches_won', 'match_win_rate']
    """
    matches_df = matches_df.copy()
    matches_df['draws'] = matches_df['draws'].fillna(0)
   
    # Player 1 view
    p1 = matches_df[['season_id', 'player1', 'player1Wins', 'player2Wins', 'draws']].copy()
    p1 = p1.rename(columns={'player1': 'player', 'player1Wins': 'games_won'})
    p1['games_played'] = p1['games_won'] + p1['player2Wins']  # Exclude draws
    p1['games_drawn'] = p1['draws']
    p1['matches_played'] = 1
    p1['matches_won'] = (p1['games_won'] > p1['player2Wins']).astype(int)
   
    # Player 2 view
    p2 = matches_df[['season_id', 'player2', 'player2Wins', 'player1Wins', 'draws']].copy()
    p2 = p2.rename(columns={'player2': 'player', 'player2Wins': 'games_won'})
    p2['games_played'] = p2['games_won'] + p2['player1Wins']  # Exclude draws
    p2['games_drawn'] = p2['draws']
    p2['matches_played'] = 1
    p2['matches_won'] = (p2['games_won'] > p2['player1Wins']).astype(int)
   
    # Combine both player views
    all_players = pd.concat([p1, p2], ignore_index=True)
   
    # Aggregate by player and season
    result = all_players.groupby(['season_id', 'player']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        games_drawn=('games_drawn', 'sum'),
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
   
    # Calculate win rates
    result['game_win_rate'] = result['games_won'] / result['games_played']
    result['match_win_rate'] = result['matches_won'] / result['matches_played']
   
    result = result[['season_id', 'player', 'games_played', 'games_won', 'games_drawn', 'game_win_rate',
                     'matches_played', 'matches_won', 'match_win_rate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each player
    result_all = all_players.groupby('player').agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        games_drawn=('games_drawn', 'sum'),
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    result_all['season_id'] = 'Season-All'
    result_all['game_win_rate'] = result_all['games_won'] / result_all['games_played']
    result_all['match_win_rate'] = result_all['matches_won'] / result_all['matches_played']
    
    result_all = result_all[['season_id', 'player', 'games_played', 'games_won', 'games_drawn', 'game_win_rate',
                             'matches_played', 'matches_won', 'match_win_rate']]
    
    # Combine with per-season results
    result = pd.concat([result, result_all], ignore_index=True)
    
    return result

def calculate_vs_player_stats(matches_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates winrates and match counts for each player against each opponent.
    Returns:
        DataFrame with:
        ['season_id', 'player', 'opponent', 'games_played_vs', 'games_won_vs', 'game_win_rate_vs',
         'matches_played_vs', 'matches_won_vs', 'match_win_rate_vs']
    """
    matches_df = matches_df.copy()
    matches_df['draws'] = matches_df['draws'].fillna(0)
    
    # View from player1
    p1 = matches_df[['season_id', 'player1', 'player2', 'player1Wins', 'player2Wins', 'draws']].copy()
    p1 = p1.rename(columns={
        'player1': 'player',
        'player2': 'opponent',
        'player1Wins': 'games_won_vs',
        'player2Wins': 'games_lost_vs'
    })
    p1['games_played_vs'] = p1['games_won_vs'] + p1['games_lost_vs']  
    p1['matches_played_vs'] = 1  # Each row is exactly 1 match
    p1['matches_won_vs'] = (p1['games_won_vs'] > p1['games_lost_vs']).astype(int)
    
    # View from player2
    p2 = matches_df[['season_id', 'player2', 'player1', 'player2Wins', 'player1Wins', 'draws']].copy()
    p2 = p2.rename(columns={
        'player2': 'player',
        'player1': 'opponent',
        'player2Wins': 'games_won_vs',
        'player1Wins': 'games_lost_vs'
    })
    p2['games_played_vs'] = p2['games_won_vs'] + p2['games_lost_vs']
    p2['matches_played_vs'] = 1  # Each row is exactly 1 match
    p2['matches_won_vs'] = (p2['games_won_vs'] > p2['games_lost_vs']).astype(int)
    
    all_vs = pd.concat([p1, p2], ignore_index=True)
    result = all_vs.groupby(['season_id', 'player', 'opponent']).agg(
        games_played_vs=('games_played_vs', 'sum'),
        games_won_vs=('games_won_vs', 'sum'),
        matches_played_vs=('matches_played_vs', 'sum'),
        matches_won_vs=('matches_won_vs', 'sum')
    ).reset_index()
    
    result['game_win_rate_vs'] = result['games_won_vs'] / result['games_played_vs']
    result['match_win_rate_vs'] = result['matches_won_vs'] / result['matches_played_vs']
    
    result = result[['season_id', 'player', 'opponent',
                     'games_played_vs', 'games_won_vs', 'game_win_rate_vs',
                     'matches_played_vs', 'matches_won_vs', 'match_win_rate_vs']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    result_all = all_vs.groupby(['player', 'opponent']).agg(
        games_played_vs=('games_played_vs', 'sum'),
        games_won_vs=('games_won_vs', 'sum'),
        matches_played_vs=('matches_played_vs', 'sum'),
        matches_won_vs=('matches_won_vs', 'sum')
    ).reset_index()
    
    result_all['season_id'] = 'Season-All'
    result_all['game_win_rate_vs'] = result_all['games_won_vs'] / result_all['games_played_vs']
    result_all['match_win_rate_vs'] = result_all['matches_won_vs'] / result_all['matches_played_vs']
    
    result_all = result_all[['season_id', 'player', 'opponent',
                             'games_played_vs', 'games_won_vs', 'game_win_rate_vs',
                             'matches_played_vs', 'matches_won_vs', 'match_win_rate_vs']]
    
    result = pd.concat([result, result_all], ignore_index=True)
    
    return result

def calculate_card_archetype_match_winrate_per_season(matches_df: pd.DataFrame,
                                                      decks_df: pd.DataFrame,
                                                      card_availability_map: dict,
                                                      drafts_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates per-season match winrate for each card within each archetype.
    Args:
        matches_df: DataFrame with match results
        decks_df: DataFrame with drafted decks (must have season_id, draft_id, player, scryfallId, archetype)
        card_availability_map: dict of {season_id -> set of scryfallIds available that season}
        drafts_df: DataFrame with draft metadata (must have season_id, draft_id)
    Returns:
        DataFrame with columns:
        ['season_id', 'scryfallId', 'archetype', 'matches_played', 'matches_won', 'match_winrate']
    """
    # Deduplicate to unique card-per-player-per-draft
    card_drafts = decks_df[['season_id', 'draft_id', 'player', 'scryfallId', 'archetype']].drop_duplicates()
    # Only keep valid seasons (those with drafts)
    valid_seasons = set(drafts_df['season_id'].unique())
    availability_rows = []
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            for card in cards:
                availability_rows.append({'season_id': season, 'scryfallId': card})
    availability_df = pd.DataFrame(availability_rows)
    # Keep only drafts with available cards
    valid_card_drafts = card_drafts.merge(
        availability_df,
        on=['season_id', 'scryfallId'],
        how='inner'
    )
    # Merge onto matches: player1 perspective
    merged_p1 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player1'}),
        on=['season_id', 'draft_id', 'player1'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p1', 'archetype': 'archetype_p1'})
    # player2 perspective
    merged_p2 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player2'}),
        on=['season_id', 'draft_id', 'player2'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p2', 'archetype': 'archetype_p2'})
    # Long format
    p1_long = merged_p1[['season_id', 'match_id', 'card_p1', 'archetype_p1', 'player1Wins', 'player2Wins']].rename(
        columns={'card_p1': 'scryfallId', 'archetype_p1': 'archetype'}
    )
    p2_long = merged_p2[['season_id', 'match_id', 'card_p2', 'archetype_p2', 'player2Wins', 'player1Wins']].rename(
        columns={'card_p2': 'scryfallId', 'archetype_p2': 'archetype'}
    )
    p1_long = p1_long.dropna(subset=['scryfallId', 'archetype'])
    p2_long = p2_long.dropna(subset=['scryfallId', 'archetype'])
    p1_long['matches_played'] = 1
    p1_long['matches_won'] = (p1_long['player1Wins'] > p1_long['player2Wins']).astype(int)
    p2_long['matches_played'] = 1
    p2_long['matches_won'] = (p2_long['player2Wins'] > p2_long['player1Wins']).astype(int)
    all_players = pd.concat([p1_long, p2_long], ignore_index=True)
    # Drop duplicates per match_id, season, card, archetype (avoid double-counting same card in same match)
    all_players = all_players.drop_duplicates(subset=['season_id', 'match_id', 'scryfallId', 'archetype'])
    # Aggregate
    aggregated = all_players.groupby(['season_id', 'scryfallId', 'archetype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    aggregated['match_winrate'] = aggregated.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    result = aggregated[['season_id', 'scryfallId', 'archetype', 'matches_played', 'matches_won', 'match_winrate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each card-archetype pair
    all_seasons_agg = all_players.groupby(['scryfallId', 'archetype']).agg(
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    all_seasons_agg['season_id'] = 'Season-All'
    all_seasons_agg['match_winrate'] = all_seasons_agg.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    
    all_seasons_result = all_seasons_agg[['season_id', 'scryfallId', 'archetype', 'matches_played', 'matches_won', 'match_winrate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result

def calculate_card_archetype_game_winrate_per_season(matches_df: pd.DataFrame,
                                                     decks_df: pd.DataFrame,
                                                     card_availability_map: dict,
                                                     drafts_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates per-season game winrate for each card within each archetype.
    Args:
        matches_df: DataFrame with match results
        decks_df: DataFrame with drafted decks (must have season_id, draft_id, player, scryfallId, archetype)
        card_availability_map: dict of {season_id -> set of scryfallIds available that season}
        drafts_df: DataFrame with draft metadata (must have season_id, draft_id)
    Returns:
        DataFrame with columns:
        ['season_id', 'scryfallId', 'archetype', 'games_played', 'games_won', 'game_winrate']
    """
    # Deduplicate to unique card-per-player-per-draft
    card_drafts = decks_df[['season_id', 'draft_id', 'player', 'scryfallId', 'archetype']].drop_duplicates()
    # Only keep valid seasons (those with drafts)
    valid_seasons = set(drafts_df['season_id'].unique())
    availability_rows = []
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            for card in cards:
                availability_rows.append({'season_id': season, 'scryfallId': card})
    availability_df = pd.DataFrame(availability_rows)
    # Keep only drafts with available cards
    valid_card_drafts = card_drafts.merge(
        availability_df,
        on=['season_id', 'scryfallId'],
        how='inner'
    )
    # Merge onto matches: player1 perspective
    merged_p1 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player1'}),
        on=['season_id', 'draft_id', 'player1'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p1', 'archetype': 'archetype_p1'})
    # player2 perspective
    merged_p2 = matches_df.merge(
        valid_card_drafts.rename(columns={'player': 'player2'}),
        on=['season_id', 'draft_id', 'player2'],
        how='left'
    ).rename(columns={'scryfallId': 'card_p2', 'archetype': 'archetype_p2'})
    # Long format
    p1_long = merged_p1[['season_id', 'match_id', 'card_p1', 'archetype_p1', 'player1Wins', 'player2Wins']].rename(
        columns={'card_p1': 'scryfallId', 'archetype_p1': 'archetype'}
    )
    p2_long = merged_p2[['season_id', 'match_id', 'card_p2', 'archetype_p2', 'player2Wins', 'player1Wins']].rename(
        columns={'card_p2': 'scryfallId', 'archetype_p2': 'archetype'}
    )
    p1_long = p1_long.dropna(subset=['scryfallId', 'archetype'])
    p2_long = p2_long.dropna(subset=['scryfallId', 'archetype'])
    # Count games
    p1_long['games_played'] = p1_long['player1Wins'] + p1_long['player2Wins']
    p1_long['games_won'] = p1_long['player1Wins']
    p2_long['games_played'] = p2_long['player2Wins'] + p2_long['player1Wins']
    p2_long['games_won'] = p2_long['player2Wins']
    all_players = pd.concat([p1_long, p2_long], ignore_index=True)
    # Drop duplicates per match_id, season, card, archetype
    all_players = all_players.drop_duplicates(subset=['season_id', 'match_id', 'scryfallId', 'archetype'])
    # Aggregate
    aggregated = all_players.groupby(['season_id', 'scryfallId', 'archetype']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    aggregated['game_winrate'] = aggregated.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    result = aggregated[['season_id', 'scryfallId', 'archetype', 'games_played', 'games_won', 'game_winrate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each card-archetype pair
    all_seasons_agg = all_players.groupby(['scryfallId', 'archetype']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum')
    ).reset_index()
    
    all_seasons_agg['season_id'] = 'Season-All'
    all_seasons_agg['game_winrate'] = all_seasons_agg.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    
    all_seasons_result = all_seasons_agg[['season_id', 'scryfallId', 'archetype', 'games_played', 'games_won', 'game_winrate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result

def calculate_card_archetype_count_per_season(decks_df: pd.DataFrame,
                                              card_availability_map: dict,
                                              drafts_df: pd.DataFrame) -> pd.DataFrame:
    """
    Count how many times each card was drafted within each archetype per season.
    Args:
        decks_df: DataFrame with drafted decks (season_id, draft_id, player, scryfallId, archetype)
        card_availability_map: dict of {season_id -> set of available scryfallIds}
        drafts_df: DataFrame with draft metadata (season_id, draft_id)
    Returns:
        DataFrame with columns:
        ['season_id', 'scryfallId', 'archetype', 'count']
    """
    # Deduplicate: card-per-player-per-draft
    card_drafts = decks_df[['season_id', 'draft_id', 'player', 'scryfallId', 'archetype']].drop_duplicates()
    # Valid seasons (those in drafts)
    valid_seasons = set(drafts_df['season_id'].unique())
    # Build availability dataframe
    availability_rows = []
    for season, cards in card_availability_map.items():
        if season in valid_seasons:
            for card in cards:
                availability_rows.append({'season_id': season, 'scryfallId': card})
    availability_df = pd.DataFrame(availability_rows)
    # Keep only cards available that season
    valid_card_drafts = card_drafts.merge(
        availability_df,
        on=['season_id', 'scryfallId'],
        how='inner'
    )
    # Count occurrences
    counts = valid_card_drafts.groupby(['season_id', 'scryfallId', 'archetype']).size().reset_index(name='count')
    result = counts[['season_id', 'scryfallId', 'archetype', 'count']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Count across all seasons for each card-archetype pair
    counts_all = valid_card_drafts.groupby(['scryfallId', 'archetype']).size().reset_index(name='count')
    counts_all['season_id'] = 'Season-All'
    
    all_seasons_result = counts_all[['season_id', 'scryfallId', 'archetype', 'count']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result

def calculate_colourpair_winrate_per_season(matches_df: pd.DataFrame,
                                            decks_df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates game and match winrates for each deck colour pair (guild) per season.
    Automatically computes 'winner' if missing based on player1Wins vs player2Wins.
    Args:
        matches_df: DataFrame with match results
                    (must include season_id, draft_id, match_id, player1, player2, player1Wins, player2Wins)
        decks_df: DataFrame with drafted decks (must include season_id, draft_id, player, deck_color_short)
    Returns:
        DataFrame with columns:
        ['season_id', 'deck_color_short', 'games_played', 'games_won', 'game_winrate',
         'matches_played', 'matches_won', 'match_winrate']
    """
    # Compute winner if missing
    if 'winner' not in matches_df.columns:
        matches_df['winner'] = matches_df.apply(
            lambda row: 1 if row['player1Wins'] > row['player2Wins'] else 2,
            axis=1
        )
    # Merge deck colors for player1 and player2
    merged_p1 = matches_df.merge(
        decks_df[['season_id', 'draft_id', 'player', 'deck_color_short']].rename(
            columns={'player': 'player1', 'deck_color_short': 'deck_color_short'}),
        on=['season_id', 'draft_id', 'player1'],
        how='left'
    )
    merged_p2 = matches_df.merge(
        decks_df[['season_id', 'draft_id', 'player', 'deck_color_short']].rename(
            columns={'player': 'player2', 'deck_color_short': 'deck_color_short'}),
        on=['season_id', 'draft_id', 'player2'],
        how='left'
    )
    # Player1 perspective
    p1_long = merged_p1[['season_id', 'match_id', 'deck_color_short', 'player1Wins', 'player2Wins', 'winner']].copy()
    p1_long['games_played'] = p1_long['player1Wins'] + p1_long['player2Wins']
    p1_long['games_won'] = p1_long['player1Wins']
    p1_long['matches_played'] = 1
    p1_long['matches_won'] = (p1_long['winner'] == 1).astype(int)
    # Player2 perspective
    p2_long = merged_p2[['season_id', 'match_id', 'deck_color_short', 'player2Wins', 'player1Wins', 'winner']].copy()
    p2_long['games_played'] = p2_long['player2Wins'] + p2_long['player1Wins']
    p2_long['games_won'] = p2_long['player2Wins']
    p2_long['matches_played'] = 1
    p2_long['matches_won'] = (p2_long['winner'] == 2).astype(int)
    # Standardize columns by dropping unused columns
    p1_long = p1_long.rename(columns={'player1Wins': 'x'})
    p2_long = p2_long.rename(columns={'player2Wins': 'x'})
    # Concatenate both perspectives
    all_players = pd.concat([p1_long, p2_long], ignore_index=True)
    all_players = all_players.dropna(subset=['deck_color_short'])
    # Drop duplicates at (season_id, match_id, deck_color_short) granularity
    all_players = all_players.drop_duplicates(subset=['season_id', 'match_id', 'deck_color_short'])
    # Aggregate stats per season & colour pair
    aggregated = all_players.groupby(['season_id', 'deck_color_short']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum'),
    ).reset_index()
    # Compute winrates
    aggregated['game_winrate'] = aggregated.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    aggregated['match_winrate'] = aggregated.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    result = aggregated[['season_id', 'deck_color_short', 'games_played', 'games_won', 'game_winrate',
                         'matches_played', 'matches_won', 'match_winrate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each colour pair
    aggregated_all = all_players.groupby('deck_color_short').agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        matches_played=('matches_played', 'sum'),
        matches_won=('matches_won', 'sum'),
    ).reset_index()
    
    aggregated_all['season_id'] = 'Season-All'
    aggregated_all['game_winrate'] = aggregated_all.apply(
        lambda row: row['games_won'] / row['games_played'] if row['games_played'] > 0 else 0,
        axis=1
    )
    aggregated_all['match_winrate'] = aggregated_all.apply(
        lambda row: row['matches_won'] / row['matches_played'] if row['matches_played'] > 0 else 0,
        axis=1
    )
    
    all_seasons_result = aggregated_all[['season_id', 'deck_color_short', 'games_played', 'games_won', 'game_winrate',
                                         'matches_played', 'matches_won', 'match_winrate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result
def calculate_colour_winrate_vectorized(drafted_decks_df, matches_df):
    """
    Calculate game and match win rates per colour per season (vectorized).

    Parameters:
    - drafted_decks_df: columns ['season_id','draft_id','player','deck_color_short']
    - matches_df: columns ['season_id','draft_id','match_id','player1','player2','player1Wins','player2Wins']

    Returns:
    - DataFrame with ['season_id','color','games_played','games_won','game_winrate',
                      'matches_played','matches_won','match_winrate']
    """
    import pandas as pd
    
    # Get unique player-draft combinations with their colors
    player_colors = drafted_decks_df[['season_id', 'draft_id', 'player', 'deck_color_short']].drop_duplicates()
    
    # Expand colors - each deck_color_short might contain multiple colors (e.g., 'WU' -> ['W', 'U'])
    color_rows = []
    for _, row in player_colors.iterrows():
        colors_str = row['deck_color_short']
        if pd.isna(colors_str):
            continue
        # Extract individual colors from color combination (e.g., 'WU' -> 'W', 'U')
        individual_colors = list(colors_str)
        for color in individual_colors:
            color_rows.append({
                'season_id': row['season_id'],
                'draft_id': row['draft_id'], 
                'player': row['player'],
                'color': color
            })
    
    player_colors_expanded = pd.DataFrame(color_rows)
    
    if player_colors_expanded.empty:
        # Return empty DataFrame with correct structure
        return pd.DataFrame(columns=['season_id', 'color', 'games_played', 'games_won', 'game_winrate',
                                   'matches_played', 'matches_won', 'match_winrate'])
    
    # Merge colors for player1 in matches
    merged_p1 = matches_df.merge(
        player_colors_expanded.rename(columns={'player': 'player1', 'color': 'color_p1'}),
        on=['season_id', 'draft_id', 'player1'],
        how='left'
    )
    
    # Merge colors for player2 in matches  
    merged_p2 = matches_df.merge(
        player_colors_expanded.rename(columns={'player': 'player2', 'color': 'color_p2'}),
        on=['season_id', 'draft_id', 'player2'], 
        how='left'
    )
    
    # Player1 perspective - long format
    p1_long = merged_p1[['season_id', 'match_id', 'color_p1', 'player1Wins', 'player2Wins']].rename(
        columns={'color_p1': 'color'}
    ).dropna(subset=['color'])
    
    p1_long['games_played'] = p1_long['player1Wins'] + p1_long['player2Wins'] 
    p1_long['games_won'] = p1_long['player1Wins']
    p1_long['matches_played'] = 1
    p1_long['matches_won'] = (p1_long['player1Wins'] > p1_long['player2Wins']).astype(int)
    
    # Player2 perspective - long format
    p2_long = merged_p2[['season_id', 'match_id', 'color_p2', 'player2Wins', 'player1Wins']].rename(
        columns={'color_p2': 'color'}
    ).dropna(subset=['color'])
    
    p2_long['games_played'] = p2_long['player2Wins'] + p2_long['player1Wins']
    p2_long['games_won'] = p2_long['player2Wins'] 
    p2_long['matches_played'] = 1
    p2_long['matches_won'] = (p2_long['player2Wins'] > p2_long['player1Wins']).astype(int)
    
    # Combine both perspectives
    all_colors = pd.concat([p1_long, p2_long], ignore_index=True)
    
    # Drop duplicates to avoid double-counting same color in same match
    all_colors = all_colors.drop_duplicates(subset=['season_id', 'match_id', 'color'])
    
    # Aggregate by season and color
    result = all_colors.groupby(['season_id', 'color']).agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        matches_played=('matches_played', 'sum'), 
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    # Calculate win rates
    result['game_winrate'] = result['games_won'] / result['games_played']
    result['match_winrate'] = result['matches_won'] / result['matches_played']
    
    result = result[['season_id', 'color', 'games_played', 'games_won', 'game_winrate',
                     'matches_played', 'matches_won', 'match_winrate']]
    
    # ===== ADD "SEASON-ALL" AGGREGATE =====
    # Aggregate across all seasons for each color
    result_all = all_colors.groupby('color').agg(
        games_played=('games_played', 'sum'),
        games_won=('games_won', 'sum'),
        matches_played=('matches_played', 'sum'), 
        matches_won=('matches_won', 'sum')
    ).reset_index()
    
    result_all['season_id'] = 'Season-All'
    result_all['game_winrate'] = result_all['games_won'] / result_all['games_played']
    result_all['match_winrate'] = result_all['matches_won'] / result_all['matches_played']
    
    all_seasons_result = result_all[['season_id', 'color', 'games_played', 'games_won', 'game_winrate',
                                     'matches_played', 'matches_won', 'match_winrate']]
    
    # Combine with per-season results
    result = pd.concat([result, all_seasons_result], ignore_index=True)
    
    return result