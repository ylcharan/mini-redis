package com.miniredis.command;

/**
 * A parsed Redis command, holding the command type, raw name, and arguments.
 */
public class Command {

    private final CommandType type;
    private final String      rawName;
    private final String[]    args;

    public Command(CommandType type, String rawName, String[] args) {
        this.type    = type;
        this.rawName = rawName;
        this.args    = args;
    }

    public CommandType getType()    { return type;    }
    public String      getRawName() { return rawName; }
    public String[]    getArgs()    { return args;    }

    /** Get argument at position (0-based), or null if out of range */
    public String arg(int index) {
        return (index < args.length) ? args[index] : null;
    }

    /** Get argument at position as long, or defaultValue if missing/invalid */
    public long argAsLong(int index, long defaultValue) {
        String v = arg(index);
        if (v == null) return defaultValue;
        try { return Long.parseLong(v); }
        catch (NumberFormatException e) { return defaultValue; }
    }

    public int argCount() { return args.length; }

    @Override
    public String toString() {
        return rawName + " " + String.join(" ", args);
    }
}
