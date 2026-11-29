"""Name data shared by the generator and entity resolution."""

# Formal first name to common nickname.
NICKNAMES = {
    "William": "Bill", "Robert": "Bob", "Richard": "Rick", "James": "Jim",
    "John": "Jon", "Michael": "Mike", "Joseph": "Joe", "Thomas": "Tom",
    "Christopher": "Chris", "Daniel": "Dan", "Matthew": "Matt", "Anthony": "Tony",
    "Elizabeth": "Liz", "Jennifer": "Jen", "Katherine": "Kate", "Margaret": "Peggy",
    "Patricia": "Pat", "Susan": "Sue", "Rebecca": "Becky", "Jessica": "Jess",
}

# Nickname back to formal name, used to treat "Bill" and "William" as the
# same first name when comparing sellers.
CANONICAL_FIRST_NAME = {nick.lower(): formal.lower() for formal, nick in NICKNAMES.items()}
