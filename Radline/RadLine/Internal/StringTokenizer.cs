using System.Collections.Generic;

namespace RadLine
{
    internal static class StringTokenizer
    {
        public static IEnumerable<string> Tokenize(string text, IReadOnlyList<string>? compoundWords = null)
        {
            bool isOpen = false;
            string buffer = string.Empty;

            for (int index = 0; index < text.Length; index++)
            {
                char character = text[index];

                // Comments are only recognized outside of quoted strings.
                if (!isOpen)
                {
                    // Line comment: -- to the end of the line.
                    if (character == '-' && index + 1 < text.Length && text[index + 1] == '-')
                    {
                        if (buffer.Length > 0)
                        {
                            yield return buffer;
                            buffer = string.Empty;
                        }

                        yield return text.Substring(index);
                        yield break;
                    }

                    // Block comment: /* ... */ (or to end of line when unterminated).
                    if (character == '/' && index + 1 < text.Length && text[index + 1] == '*')
                    {
                        if (buffer.Length > 0)
                        {
                            yield return buffer;
                            buffer = string.Empty;
                        }

                        int end = text.IndexOf("*/", index + 2, System.StringComparison.Ordinal);
                        if (end < 0)
                        {
                            yield return text.Substring(index);
                            yield break;
                        }

                        yield return text.Substring(index, end + 2 - index);
                        index = end + 1;
                        continue;
                    }
                }

                // A registered hyphenated word stays one token, so that the highlighter can match it.
                if (!isOpen && buffer.Length == 0 && compoundWords is not null)
                {
                    int length = MatchCompoundWord(text, index, compoundWords);
                    if (length > 0)
                    {
                        yield return text.Substring(index, length);
                        index += length - 1;
                        continue;
                    }
                }

                if (char.IsLetterOrDigit(character) || character == '_' || character == '\"' || character == '\'' || character == '`' || isOpen)
                {
                    if (character is '\"' or '\'' or '`')
                        isOpen = !isOpen;

                    buffer += character;
                }
                else
                {
                    if (buffer.Length > 0)
                    {
                        yield return buffer;
                        buffer = string.Empty;
                    }

                    yield return new(character, 1);
                }
            }

            if (buffer.Length > 0)
                yield return buffer;
        }

        // Returns the length of the compound word that starts at the index, or zero.
        // The word must not be a part of a longer word or hyphenated name.
        private static int MatchCompoundWord(string text, int index, IReadOnlyList<string> compoundWords)
        {
            if (index > 0 && IsNameCharacter(text[index - 1]))
                return 0;

            for (int i = 0; i < compoundWords.Count; i++)
            {
                string word = compoundWords[i];
                int end = index + word.Length;

                if (end <= text.Length &&
                    string.Compare(text, index, word, 0, word.Length, System.StringComparison.OrdinalIgnoreCase) == 0 &&
                    (end == text.Length || !IsNameCharacter(text[end])))
                    return word.Length;
            }

            return 0;
        }

        private static bool IsNameCharacter(char character)
            => char.IsLetterOrDigit(character) || character == '_' || character == '-';
    }
}
