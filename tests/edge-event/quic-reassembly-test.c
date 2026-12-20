/* Exercise the reassembly code linked into the host proxy before packaging. */
#include <haproxy/ncbuf.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define check(expr) do { if (!(expr)) { \
	fprintf(stderr, "QUIC reassembly failed at line %d: %s\n", __LINE__, #expr); \
	exit(1); \
} } while (0)

static char data[256];
static char storage[128];

static void compare_prefix(struct ncbuf *b, unsigned base, unsigned length)
{
	unsigned i;

	check(ncb_data(b, 0) == length);
	for (i = 0; i < length; i++)
		check(b->area[(b->head + i) % b->size] == data[base + i]);
}

/* A later frame is already present when the sender retransmits the first
 * missing bytes as two frames. Neither frame can be combined by the peer. */
static void split_prefix(struct ncbuf *b, unsigned head, unsigned left, unsigned right)
{
	const unsigned boundary = left + right;
	char conflict;

	ncb_init(b, head);
	check(ncb_add(b, boundary, data + boundary, 12, NCB_ADD_COMPARE) == NCB_RET_OK);
	check(ncb_add(b, 0, data, left, NCB_ADD_COMPARE) == NCB_RET_OK);
	compare_prefix(b, 0, left);
	check(ncb_is_fragmented(b));
	check(ncb_total_data(b) == left + 12);
	check(ncb_advance(b, left) == NCB_RET_OK);
	check(!ncb_is_empty(b));
	compare_prefix(b, left, 0);
	check(ncb_data(b, right) == 12);
	check(ncb_add(b, right + 12, data + boundary + 12, 3, NCB_ADD_COMPARE) == NCB_RET_OK);

	/* A final retransmission must still agree with stored bytes. */
	conflict = data[boundary + 1] ^ 1;
	check(ncb_add(b, right + 1, &conflict, 1, NCB_ADD_COMPARE) == NCB_RET_DATA_REJ);
	check(ncb_add(b, 0, data + left, right + 1, NCB_ADD_COMPARE) == NCB_RET_OK);
	compare_prefix(b, left, right + 15);
	check(!ncb_is_fragmented(b));
	check(ncb_advance(b, right + 15) == NCB_RET_OK);
	check(ncb_is_empty(b));
}

/* Check fragmented writes and reads against a flat byte-by-byte reference.
 * One seed is sufficient for reproducible release checks. */
static unsigned draw(unsigned limit)
{
	static unsigned state = 0x7ea24d5e;

	state = state * 1664525u + 1013904223u;
	return (state >> 8) % limit;
}

static void fragmented(struct ncbuf *b, unsigned rounds)
{
	unsigned char present[sizeof(storage)] = {0};
	unsigned i, round, cursor = 0, size = ncb_size(b);
	char segment[sizeof(storage)];

	ncb_init(b, 0);
	for (round = 0; round < rounds; ++round) {
		unsigned off = draw(4) ? draw(size) : 0;
		unsigned len = 1 + draw(size - off);
		unsigned prefix = 0, count = 0, advance;
		enum ncb_ret result;

		while (prefix < size && present[prefix])
			++prefix;
		for (i = 0; i < len; ++i)
			segment[i] = (char)(cursor + off + i);
		result = ncb_add(b, off, segment, len, NCB_ADD_COMPARE);
		if (off <= prefix)
			check(result == NCB_RET_OK);
		if (result == NCB_RET_OK)
			memset(present + off, 1, len);
		else
			check(result == NCB_RET_GAP_SIZE);

		for (i = 0; i < size; ++i) {
			if (!present[i])
				continue;
			check(b->area[(b->head + i) % b->size] == (char)(cursor + i));
			++count;
		}
		while (prefix < size && present[prefix])
			++prefix;
		check(ncb_total_data(b) == count);
		check(ncb_data(b, 0) == prefix);
		check(ncb_is_empty(b) == !count);
		check(ncb_is_full(b) == (count == size));
		check(ncb_is_fragmented(b) == (prefix != count));

		advance = draw(prefix + 1);
		check(ncb_advance(b, advance) == NCB_RET_OK);
		memmove(present, present + advance, size - advance);
		memset(present + size - advance, 0, advance);
		cursor += advance;
	}
}

int main(void)
{
	unsigned i, j;
	struct ncbuf b = ncb_make(storage, sizeof(storage), 0);

	for (i = 0; i < sizeof(data); ++i)
		data[i] = (char)i;

	split_prefix(&b, 0, 6, 6);
	for (i = 0; i < sizeof(storage); ++i)
		for (j = 1; j < NCB_GAP_MIN_SZ; ++j)
			split_prefix(&b, i, 12, j);
	fragmented(&b, 20000);
	return 0;
}
