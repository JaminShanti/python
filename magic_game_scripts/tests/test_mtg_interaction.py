from magic_game_scripts import mtg_scanner_tool as interaction


def _meta(name, type_line, oracle_text, cmc=1):
    return {
        "name": name,
        "type_line": type_line,
        "oracle_text": oracle_text,
        "cmc": float(cmc),
    }


def test_classifies_core_cedh_interaction_roles():
    cases = [
        (
            "Force of Will",
            "Instant",
            "You may pay 1 life and exile a blue card from your hand rather than pay this spell's mana cost.\nCounter target spell.",
            5,
            "stack_interaction",
        ),
        (
            "Deflecting Swat",
            "Instant",
            "If you control a commander, you may cast this spell without paying its mana cost.\nYou may choose new targets for target spell or ability.",
            3,
            "stack_interaction",
        ),
        (
            "Mindbreak Trap",
            "Instant — Trap",
            "If an opponent cast three or more spells this turn, you may pay {0} rather than pay this spell's mana cost.\nExile any number of target spells.",
            4,
            "stack_interaction",
        ),
        (
            "Silence",
            "Instant",
            "Your opponents can't cast spells this turn.",
            1,
            "protection",
        ),
        (
            "Veil of Summer",
            "Instant",
            "Draw a card if an opponent has cast a blue or black spell this turn. Spells you control can't be countered this turn. You and permanents you control gain hexproof from blue and from black until end of turn.",
            1,
            "protection",
        ),
        (
            "Drannith Magistrate",
            "Creature — Human Wizard",
            "Your opponents can't cast spells from anywhere other than their hands.",
            2,
            "stax_hate",
        ),
        (
            "Collector Ouphe",
            "Creature — Ouphe",
            "Activated abilities of artifacts can't be activated.",
            2,
            "stax_hate",
        ),
        (
            "Clarion Conqueror",
            "Creature — Dragon",
            "Flying\nActivated abilities of artifacts, creatures, and planeswalkers can't be activated.",
            3,
            "stax_hate",
        ),
        (
            "Vexing Bauble",
            "Artifact",
            "Whenever a player casts a spell, if no mana was spent to cast it, counter that spell.",
            1,
            "stack_interaction",
        ),
        (
            "Aven Mindcensor",
            "Creature — Bird Wizard",
            "Flash\nIf an opponent would search a library, that player searches the top four cards of that library instead.",
            3,
            "stax_hate",
        ),
        (
            "Force of Vigor",
            "Instant",
            "If it's not your turn, you may exile a green card from your hand rather than pay this spell's mana cost.\nDestroy up to two target artifacts and/or enchantments.",
            4,
            "spot_removal",
        ),
        (
            "Snuff Out",
            "Instant",
            "If you control a Swamp, you may pay 4 life rather than pay this spell's mana cost.\nDestroy target nonblack creature. It can't be regenerated.",
            4,
            "spot_removal",
        ),
        (
            "Dismember",
            "Instant",
            "Target creature gets -5/-5 until end of turn.",
            3,
            "spot_removal",
        ),
        (
            "Flare of Malice",
            "Instant",
            "You may sacrifice a nontoken black creature rather than pay this spell's mana cost.\nEach opponent sacrifices a creature or planeswalker with the greatest mana value among creatures and planeswalkers they control.",
            4,
            "spot_removal",
        ),
        (
            "Pyrokinesis",
            "Instant",
            "You may exile a red card from your hand rather than pay this spell's mana cost.\nPyrokinesis deals 4 damage divided as you choose among any number of target creatures.",
            6,
            "spot_removal",
        ),
        (
            "Toxic Deluge",
            "Sorcery",
            "As an additional cost to cast this spell, pay X life.\nAll creatures get -X/-X until end of turn.",
            3,
            "board_wipe",
        ),
        (
            "Cyclonic Rift",
            "Instant",
            "Return target nonland permanent you don't control to its owner's hand. Overload {6}{U}",
            2,
            "board_wipe",
        ),
        (
            "Boseiju, Who Endures",
            "Legendary Land",
            "{T}: Add {G}.\nChannel — {1}{G}, Discard this card: Destroy target artifact, enchantment, or nonbasic land an opponent controls.",
            0,
            "spot_removal",
        ),
        (
            "Otawara, Soaring City",
            "Legendary Land",
            "{T}: Add {U}.\nChannel — {3}{U}, Discard this card: Return target artifact, creature, enchantment, or planeswalker to its owner's hand.",
            0,
            "spot_removal",
        ),
        (
            "Sink into Stupor // Soporific Springs",
            "Instant // Land",
            "Return target spell or nonland permanent an opponent controls to its owner's hand.\n//\nAs this land enters, you may pay 3 life.",
            3,
            "spot_removal",
        ),
        (
            "Boggart Trawler // Boggart Bog",
            "Creature — Goblin // Land",
            "When this creature enters, exile target player's graveyard.\n//\nAs this land enters, you may pay 3 life.",
            3,
            "stax_hate",
        ),
        (
            "Blasphemous Act",
            "Sorcery",
            "This spell costs {1} less to cast for each creature on the battlefield.\nBlasphemous Act deals 13 damage to each creature.",
            9,
            "board_wipe",
        ),
        (
            "Sudden Shock",
            "Instant",
            "Split second (As long as this spell is on the stack, players can't cast spells or activate abilities that aren't mana abilities.)\nSudden Shock deals 2 damage to any target.",
            2,
            "spot_removal",
        ),
        (
            "Talon Gates of Madara",
            "Land — Gate",
            "When this land enters, up to one target creature phases out.",
            0,
            "protection",
        ),
    ]
    tags = {"stack_interaction": {"deflecting swat"}}
    for name, type_line, text, cmc, expected_role in cases:
        roles = interaction.classify_card_meta(
            name, meta=_meta(name, type_line, text, cmc), tags=tags
        )
        assert expected_role in roles, f"{name}: expected {expected_role} in {roles}"


def test_excludes_draw_engines_even_when_tagged_as_hatebear():
    tags = {"stax_hate": {"esper sentinel", "archivist of oghma", "rhystic study", "mystic remora"}}
    non_interaction = [
        (
            "Esper Sentinel",
            "Artifact Creature — Human Soldier",
            "Whenever an opponent casts their first noncreature spell each turn, draw a card unless that player pays {X}.",
            1,
        ),
        (
            "Archivist of Oghma",
            "Creature — Halfling Cleric",
            "Flash\nWhenever an opponent searches their library, you gain 1 life and draw a card.",
            2,
        ),
        (
            "Rhystic Study",
            "Enchantment",
            "Whenever an opponent casts a spell, you may draw a card unless that player pays {1}.",
            3,
        ),
        (
            "Mystic Remora",
            "Enchantment",
            "Whenever an opponent casts a noncreature spell, you may draw a card unless that player pays {4}.",
            1,
        ),
        (
            "Karmic Guide",
            "Creature — Angel Spirit",
            "When this creature enters, return target creature card from your graveyard to the battlefield.",
            5,
        ),
        (
            "Phyrexian Reclamation",
            "Enchantment",
            "{1}{B}, Pay 2 life: Return target creature card from your graveyard to your hand.",
            1,
        ),
        (
            "Lazotep Quarry",
            "Land — Desert",
            "{X}{2}, {T}, Sacrifice a Desert: Exile target creature card with mana value X from your graveyard.",
            0,
        ),
        (
            "Aetherflux Reservoir",
            "Artifact",
            "Pay 50 life: This artifact deals 50 damage to any target.",
            4,
        ),
        (
            "Boon of Boseiju",
            "Instant",
            "Target creature gets +X/+X until end of turn, where X is the greatest mana value among permanents you control.",
            2,
        ),
        ("Dark Ritual", "Instant", "Add {B}{B}{B}.", 1),
        (
            "Worldly Tutor",
            "Instant",
            "Search your library for a creature card, reveal it, then shuffle and put the card on top.",
            1,
        ),
    ]
    for name, type_line, text, cmc in non_interaction:
        roles = interaction.classify_card_meta(
            name, meta=_meta(name, type_line, text, cmc), tags=tags
        )
        assert roles == (), f"{name}: expected no roles, got {roles}"


def test_free_and_slow_wipe_classification():
    force = _meta(
        "Force of Will",
        "Instant",
        "You may pay 1 life and exile a blue card from your hand rather than pay this spell's mana cost. Counter target spell.",
        5,
    )
    wrath = _meta("Wrath of God", "Sorcery", "Destroy all creatures. They can't be regenerated.", 4)
    rift = _meta(
        "Cyclonic Rift",
        "Instant",
        "Return target nonland permanent you don't control to its owner's hand. Overload {6}{U}",
        2,
    )
    culling = _meta(
        "Culling Ritual",
        "Sorcery",
        "Destroy each nonland permanent with mana value 2 or less. Add {B} or {G} for each permanent destroyed this way.",
        4,
    )

    assert interaction.is_free_or_cheap_interaction(force) is True
    assert interaction.is_slow_board_wipe(wrath, {"board_wipe"}) is True
    assert interaction.is_slow_board_wipe(rift, {"spot_removal", "board_wipe"}) is False
    assert interaction.is_slow_board_wipe(culling, {"board_wipe"}) is False


def test_analyze_cards_returns_schema_dict(tmp_path):
    classifier = interaction.InteractionClassifier(str(tmp_path))
    classifier._tags = {cat: set() for cat in interaction.CATEGORIES}
    classifier._meta = {
        "force of will": _meta(
            "Force of Will",
            "Instant",
            "You may pay 1 life and exile a blue card from your hand rather than pay this spell's mana cost. Counter target spell.",
            5,
        ),
        "dark ritual": _meta("Dark Ritual", "Instant", "Add {B}{B}{B}.", 1),
    }

    report = classifier.analyze_cards(["Force of Will", "Dark Ritual"])

    assert report["total_interaction"] == 1
    assert report["by_category"] == {
        "stack_interaction": 1,
        "protection": 0,
        "spot_removal": 0,
        "board_wipe": 0,
        "stax_hate": 0,
    }
    assert report["cards"][0]["name"] == "Force of Will"
    assert report["cards"][0]["is_free_or_alt_cost"] is True
    assert report["cards"][0]["categories"] == ["stack_interaction"]
    assert report["cards"][0]["source"] == "oracle_text"


def test_split_second_reminder_text_does_not_trigger_stax_hate():
    roles = interaction.classify_card_meta(
        "Sudden Shock",
        meta=_meta(
            "Sudden Shock",
            "Instant",
            "Split second (As long as this spell is on the stack, players can't cast spells or activate abilities that aren't mana abilities.)\nSudden Shock deals 2 damage to any target.",
            2,
        ),
    )
    assert roles == ("spot_removal",)


def test_self_only_indestructible_is_not_protection():
    roles = interaction.classify_card_meta(
        "Yahenni, Undying Partisan",
        meta=_meta(
            "Yahenni, Undying Partisan",
            "Legendary Creature — Aetherborn Vampire",
            "Haste\nWhenever a creature an opponent controls dies, put a +1/+1 counter on Yahenni.\nSacrifice another creature: Yahenni gains indestructible until end of turn.",
            3,
        ),
    )
    assert roles == ()
