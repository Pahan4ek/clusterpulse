//! ClusterPulse Guard — Reference On-Chain Solana Consumer (SAS / Light ZK Attestations)
//!
//! Demonstrates how ANY Solana smart vault, copy-trading router, or autonomous AI-agent
//! treasury enforces ClusterPulse v2 risk guarantees atomically on-chain BEFORE executing
//! a swap — reading a 94-byte `ClusterPulseAttestationV2` record issued by ClusterPulse
//! via Solana Attestation Service (SAS: `22zoJMtdu4tQc2PzL74ZUT7FrwgB1Udec8DdW4yw4BdG`)
//! or verified as a Light Protocol ZK-compressed leaf.
//!
//! Layout matches `live/attestation.py` byte-for-byte (94 bytes total):
//!   [0..4]   magic            = b"CPV2"
//!   [4]      version          = 2 (u8)
//!   [5..37]  mint             = Pubkey (32B)
//!   [37..45] slot             = u64 LE
//!   [45..53] scored_at        = i64 LE
//!   [53..55] trap_risk_bps    = u16 LE (0..10000 = 0.00%..100.00%)
//!   [55]     organicity       = u8 (0..100)
//!   [56]     quadrant         = u8 (0=ORGANIC, 1=HOT_RISK, 2=BOT_CHURN, 3=LETHAL_TRAP)
//!   [57..61] flags_mask       = u32 LE (bitmask of 0-RPC / Cabal / CEX / FakeGrad flags)
//!   [61..93] features_sha256  = [u8; 32]
//!   [93]     cert_kind        = u8 (0=SCORE_RECORD, 1=CLEAN_LAUNCH_CERT, 2=TRAP_ALERT, 3=FAKE_GRAD_ALERT)

use anchor_lang::prelude::*;

declare_id!("CPGuArD222222222222222222222222222222222222");

/// Official Solana Attestation Service (SAS) Program ID.
pub const SAS_PROGRAM_ID: Pubkey = pubkey!("22zoJMtdu4tQc2PzL74ZUT7FrwgB1Udec8DdW4yw4BdG");

/// Critical bitmask flags that block execution by default:
/// bit 5 = repeat_cabal | bit 8 = fake_graduation_trap | bit 9 = amm_lp_drain
pub const CRITICAL_FLAGS_MASK: u32 = (1 << 5) | (1 << 8) | (1 << 9);

pub const ATTESTATION_MAGIC: &[u8; 4] = b"CPV2";
pub const ATTESTATION_LEN: usize = 94;

#[derive(AnchorSerialize, AnchorDeserialize, Clone, Debug, PartialEq, Eq)]
pub struct ClusterPulseAttestationV2 {
    pub magic: [u8; 4],
    pub version: u8,
    pub mint: Pubkey,
    pub slot: u64,
    pub scored_at: i64,
    pub trap_risk_bps: u16,
    pub organicity: u8,
    pub quadrant: u8,
    pub flags_mask: u32,
    pub features_sha256: [u8; 32],
    pub cert_kind: u8,
}

#[program]
pub mod clusterpulse_guard {
    use super::*;

    /// Enforces ClusterPulse v2 risk limits before a vault / trading agent executes a swap.
    /// Reverts atomically if the launch is flagged as a trap, Fake Graduation, or low organicity.
    pub fn verify_swap_guard(
        ctx: Context<VerifySwapGuard>,
        max_trap_risk_bps: u16,
        min_organicity: u8,
        require_clean_cert: bool,
        max_age_sec: i64,
    ) -> Result<()> {
        // 1. Verify the attestation account is owned by Solana Attestation Service (SAS)
        require_keys_eq!(
            *ctx.accounts.sas_attestation.owner,
            SAS_PROGRAM_ID,
            GuardError::InvalidAttestationOwner
        );

        let raw = ctx.accounts.sas_attestation.try_borrow_data()?;
        require!(raw.len() >= ATTESTATION_LEN, GuardError::MalformedAttestation);

        // Locate the 94-byte CPV2 payload inside the SAS attestation data buffer
        let offset = find_magic(&raw).ok_or(GuardError::MalformedAttestation)?;
        let att = ClusterPulseAttestationV2::try_from_slice(&raw[offset..offset + ATTESTATION_LEN])
            .map_err(|_| GuardError::MalformedAttestation)?;

        // 2. Bind attestation to the exact target token mint & check freshness
        require!(att.version == 2, GuardError::UnsupportedVersion);
        require_keys_eq!(att.mint, ctx.accounts.target_mint.key(), GuardError::MintMismatch);

        let now = Clock::get()?.unix_timestamp;
        require!(now - att.scored_at <= max_age_sec, GuardError::StaleAttestation);

        // 3. Enforce 2D Risk x Organicity policy + critical flags bitmask
        require!(
            (att.flags_mask & CRITICAL_FLAGS_MASK) == 0,
            GuardError::CriticalForensicFlag
        );
        require!(att.trap_risk_bps <= max_trap_risk_bps, GuardError::TrapRiskTooHigh);
        require!(att.organicity >= min_organicity, GuardError::LowOrganicity);
        if require_clean_cert {
            require!(att.cert_kind == 1, GuardError::MissingCleanLaunchCert);
        }

        emit!(SwapGuardPassed {
            mint: att.mint,
            trap_risk_bps: att.trap_risk_bps,
            organicity: att.organicity,
            quadrant: att.quadrant,
            cert_kind: att.cert_kind,
            slot: att.slot,
        });
        Ok(())
    }
}

fn find_magic(data: &[u8]) -> Option<usize> {
    data.windows(4).position(|w| w == ATTESTATION_MAGIC)
}

#[derive(Accounts)]
pub struct VerifySwapGuard<'info> {
    /// CHECK: Owned by Solana Attestation Service (verified in handler).
    pub sas_attestation: UncheckedAccount<'info>,
    /// CHECK: Target SPL token mint being traded.
    pub target_mint: UncheckedAccount<'info>,
    pub trader: Signer<'info>,
}

#[event]
pub struct SwapGuardPassed {
    pub mint: Pubkey,
    pub trap_risk_bps: u16,
    pub organicity: u8,
    pub quadrant: u8,
    pub cert_kind: u8,
    pub slot: u64,
}

#[error_code]
pub enum GuardError {
    #[msg("Attestation account is not owned by Solana Attestation Service (SAS)")]
    InvalidAttestationOwner,
    #[msg("Attestation data does not contain a valid 94-byte CPV2 payload")]
    MalformedAttestation,
    #[msg("Unsupported ClusterPulse attestation version")]
    UnsupportedVersion,
    #[msg("Attestation mint does not match target token mint")]
    MintMismatch,
    #[msg("Attestation timestamp exceeds max_age_sec")]
    StaleAttestation,
    #[msg("Critical forensic flag set (repeat cabal, Fake Graduation, or AMM LP drain)")]
    CriticalForensicFlag,
    #[msg("Token trap_risk_bps exceeds vault policy limit")]
    TrapRiskTooHigh,
    #[msg("Token organicity score is below vault policy threshold")]
    LowOrganicity,
    #[msg("Policy requires a ClusterPulse CLEAN_LAUNCH_CERT")]
    MissingCleanLaunchCert,
}
