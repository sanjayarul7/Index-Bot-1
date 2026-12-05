class Script:
    START_TXT = (
        "Hello {user},\n\n"
        "Private file index, range index, and forwarding bot is ready.\n"
        "Use /help to view available commands."
    )

    HELP_TXT = (
        "Private Chat Commands:\n"
        "/start - Check bot status\n"
        "/help - Show this help message"
    )

    ADMIN_HELP_TXT = (
        "\n\nOwner & Admin Commands:\n"
        "/index - Index channel messages top-to-bottom\n"
        "/aindex <chat_id> <skip> <end_id> - Index range skipping first N files up to end_id\n"
        "/setskip <number> - Set starting message offset\n"
        "/status - Check current indexing status\n"
        "/forward [skip] <id1> [id2...] - Forward files to channels (keep in DB)\n"
        "/dforward [skip] <id1> [id2...] - Forward files to channels and delete from DB\n"
        "/forwardstop - Stop active forwarding job\n"
        "/forwardstatus - Check forwarding job progress\n"
        "/addadmin <user_id> - Add an admin (Owner)\n"
        "/rmadmin <user_id> - Remove an admin (Owner)\n"
        "/listadmins - List admins\n"
        "/addchannel <channel_id> - Add a channel\n"
        "/rmchannel <channel_id> - Remove a channel\n"
        "/listchannels - List channels\n"
        "/stats - View database shard stats\n"
        "/restart - Restart the bot\n"
        "/update - Pull updates and restart"
    )


script = Script()
