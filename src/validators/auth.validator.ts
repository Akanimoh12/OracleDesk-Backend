import { z } from 'zod';

export const challengeSchema = z.object({
  address: z.string().min(1),
  memo: z.union([z.string(), z.number()]).optional(),
  pow: z
    .object({ nonce: z.string().min(1), salt: z.string().min(1) })
    .optional(),
});

export const verifySchema = z.object({
  address: z.string().min(1),
  signed: z.string().min(1),
  memo: z.union([z.string(), z.number()]).optional(),
});

export const contractVerifySchema = z.object({
  authorization_entries: z.string().min(1).max(16 * 1024),
});
